// Copyright (C) 2026 M.R. Siavash Katebzadeh <mr@katebzadeh.xyz>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

#include "waverunner_dpdk.h"

#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_errno.h>
#include <rte_flow.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>

#define WR_MAX_SHARD_FLOWS 64
#define WR_MAX_BURST 64
#define WR_ETHERNET_HEADER_LEN 14

struct wr_polled_packet {
    struct rte_mbuf *mbuf;
    struct wr_polled_packet *next;
};

struct wr_dpdk_queue {
    uint16_t port_id;
    uint16_t rx_queue;
    uint16_t tx_queue;
    uint16_t queue_count;
    uint16_t shard_offset;
    uint16_t shard_width;
    uint16_t shard_count;
    uint16_t mtu;
    struct rte_mempool *mbuf_pool;
    struct rte_flow *flows[WR_MAX_SHARD_FLOWS];
    struct wr_polled_packet *outstanding;
};

static int wr_eal_started;

static void wr_error(char *error, size_t error_len, const char *message)
{
    if (error == NULL || error_len == 0) {
        return;
    }
    snprintf(error, error_len, "%s", message == NULL ? "unknown DPDK error" : message);
}

static void wr_errno_error(char *error, size_t error_len, const char *operation)
{
    if (error == NULL || error_len == 0) {
        return;
    }
    snprintf(error, error_len, "%s failed: %s", operation, rte_strerror(rte_errno));
}

static void wr_release_tracked_packet(wr_dpdk_queue *queue, struct rte_mbuf *mbuf)
{
    struct wr_polled_packet **link = &queue->outstanding;
    while (*link != NULL) {
        if ((*link)->mbuf == mbuf) {
            struct wr_polled_packet *tracked = *link;
            *link = tracked->next;
            rte_pktmbuf_free(tracked->mbuf);
            free(tracked);
            return;
        }
        link = &(*link)->next;
    }
}

static void wr_release_outstanding_packets(wr_dpdk_queue *queue)
{
    struct wr_polled_packet *tracked = queue->outstanding;
    queue->outstanding = NULL;
    while (tracked != NULL) {
        struct wr_polled_packet *next = tracked->next;
        rte_pktmbuf_free(tracked->mbuf);
        free(tracked);
        tracked = next;
    }
}

int wr_dpdk_init(const wr_dpdk_config *config,
                 wr_dpdk_queue **out,
                 char *error,
                 size_t error_len)
{
    if (config == NULL || out == NULL) {
        wr_error(error, error_len, "invalid DPDK configuration");
        return -EINVAL;
    }
    if (config->queue_count == 0) {
        wr_error(error, error_len, "queue_count must be greater than zero");
        return -EINVAL;
    }
    if (config->rx_queue >= config->queue_count || config->tx_queue >= config->queue_count) {
        wr_error(error, error_len, "queue id is outside queue_count");
        return -EINVAL;
    }
    if (config->shard_width == 0 || config->shard_width > sizeof(uint32_t)) {
        wr_error(error, error_len, "shard_width must be between 1 and 4");
        return -EINVAL;
    }
    if (config->shard_count == 0 || config->shard_count > WR_MAX_SHARD_FLOWS) {
        wr_error(error, error_len, "shard_count must be between 1 and 64");
        return -EINVAL;
    }
    uint32_t frame_len = (uint32_t)config->mtu + WR_ETHERNET_HEADER_LEN;
    uint32_t data_room_size = RTE_PKTMBUF_HEADROOM + frame_len;
    if (config->mtu == 0 || frame_len > UINT16_MAX || data_room_size > UINT16_MAX) {
        wr_error(error,
                 error_len,
                 "payload MTU plus Ethernet header does not fit the packet buffer");
        return -EINVAL;
    }

    if (!wr_eal_started) {
        int argc = config->eal_argc;
        char **argv = (char **)config->eal_argv;
        if (argc <= 0 || argv == NULL) {
            wr_error(error, error_len, "EAL arguments are required");
            return -EINVAL;
        }
        int eal_rc = rte_eal_init(argc, argv);
        if (eal_rc < 0) {
            wr_errno_error(error, error_len, "rte_eal_init");
            return eal_rc;
        }
        wr_eal_started = 1;
    }
    if (config->port_id >= rte_eth_dev_count_avail()) {
        wr_error(error, error_len, "configured DPDK port is unavailable");
        return -ENODEV;
    }

    struct wr_dpdk_queue *queue = calloc(1, sizeof(*queue));
    if (queue == NULL) {
        wr_error(error, error_len, "queue allocation failed");
        return -ENOMEM;
    }
    queue->port_id = config->port_id;
    queue->rx_queue = config->rx_queue;
    queue->tx_queue = config->tx_queue;
    queue->queue_count = config->queue_count;
    queue->shard_offset = config->shard_offset;
    queue->shard_width = config->shard_width;
    queue->shard_count = config->shard_count;
    queue->mtu = config->mtu;

    char pool_name[64];
    snprintf(pool_name,
             sizeof(pool_name),
             "chaapar_wr_%" PRIu16 "_%" PRIu16,
             queue->port_id,
             queue->rx_queue);
    uint32_t mbuf_count = config->mbuf_count == 0 ? 8192 : config->mbuf_count;
    uint32_t cache_size = config->mbuf_cache_size == 0 ? 256 : config->mbuf_cache_size;
    queue->mbuf_pool = rte_pktmbuf_pool_create(pool_name,
                                                mbuf_count,
                                                cache_size,
                                                0,
                                                 data_room_size,
                                                rte_socket_id());
    if (queue->mbuf_pool == NULL) {
        wr_errno_error(error, error_len, "rte_pktmbuf_pool_create");
        free(queue);
        return -rte_errno;
    }

    struct rte_eth_conf port_config;
    memset(&port_config, 0, sizeof(port_config));
    port_config.rxmode.mq_mode = RTE_ETH_MQ_RX_NONE;
    port_config.txmode.mq_mode = RTE_ETH_MQ_TX_NONE;
    int rc = rte_eth_dev_configure(
        queue->port_id, queue->queue_count, queue->queue_count, &port_config);
    if (rc < 0) {
        wr_errno_error(error, error_len, "rte_eth_dev_configure");
        wr_dpdk_close(queue);
        return rc;
    }

    uint16_t rx_desc = config->rx_desc == 0 ? 1024 : config->rx_desc;
    uint16_t tx_desc = config->tx_desc == 0 ? 1024 : config->tx_desc;
    int socket_id = rte_eth_dev_socket_id(queue->port_id);
    if (socket_id < 0) {
        socket_id = rte_socket_id();
    }
    for (uint16_t queue_id = 0; queue_id < queue->queue_count; queue_id++) {
        rc = rte_eth_rx_queue_setup(queue->port_id,
                                    queue_id,
                                    rx_desc,
                                    socket_id,
                                    NULL,
                                    queue->mbuf_pool);
        if (rc < 0) {
            wr_errno_error(error, error_len, "rte_eth_rx_queue_setup");
            wr_dpdk_close(queue);
            return rc;
        }
        rc = rte_eth_tx_queue_setup(queue->port_id, queue_id, tx_desc, socket_id, NULL);
        if (rc < 0) {
            wr_errno_error(error, error_len, "rte_eth_tx_queue_setup");
            wr_dpdk_close(queue);
            return rc;
        }
    }
    rc = rte_eth_dev_start(queue->port_id);
    if (rc < 0) {
        wr_errno_error(error, error_len, "rte_eth_dev_start");
        wr_dpdk_close(queue);
        return rc;
    }
    if (config->mtu != 0) {
        rc = rte_eth_dev_set_mtu(queue->port_id, config->mtu);
        if (rc < 0) {
            wr_errno_error(error, error_len, "rte_eth_dev_set_mtu");
            wr_dpdk_close(queue);
            return rc;
        }
    }
    rte_eth_promiscuous_enable(queue->port_id);
    *out = queue;
    return 0;
}

void wr_dpdk_close(wr_dpdk_queue *queue)
{
    if (queue == NULL) {
        return;
    }
    for (size_t shard = 0; shard < WR_MAX_SHARD_FLOWS; shard++) {
        if (queue->flows[shard] != NULL) {
            struct rte_flow_error flow_error;
            rte_flow_destroy(queue->port_id, queue->flows[shard], &flow_error);
        }
    }
    wr_release_outstanding_packets(queue);
    rte_eth_dev_stop(queue->port_id);
    rte_eth_dev_close(queue->port_id);
    if (queue->mbuf_pool != NULL) {
        rte_mempool_free(queue->mbuf_pool);
    }
    free(queue);
}

int wr_dpdk_get_mac(wr_dpdk_queue *queue, uint8_t mac[6])
{
    if (queue == NULL || mac == NULL) {
        return -EINVAL;
    }

    struct rte_ether_addr address;
    int rc = rte_eth_macaddr_get(queue->port_id, &address);
    if (rc < 0) {
        return rc;
    }
    memcpy(mac, address.addr, 6);
    return 0;
}

size_t wr_dpdk_poll_queue(wr_dpdk_queue *queue,
                          uint16_t queue_id,
                          wr_packet_buffer *packets,
                          size_t packet_capacity)
{
    if (queue == NULL || queue_id >= queue->queue_count || packets == NULL ||
        packet_capacity == 0) {
        return 0;
    }
    if (packet_capacity > WR_MAX_BURST) {
        packet_capacity = WR_MAX_BURST;
    }
    struct rte_mbuf *mbufs[WR_MAX_BURST];
    uint16_t count = rte_eth_rx_burst(queue->port_id,
                                      queue_id,
                                      mbufs,
                                      (uint16_t)packet_capacity);
    size_t output = 0;
    for (uint16_t index = 0; index < count; index++) {
        struct rte_mbuf *mbuf = mbufs[index];
        uint32_t packet_len = rte_pktmbuf_pkt_len(mbuf);
        uint32_t capacity = rte_pktmbuf_data_len(mbuf) + rte_pktmbuf_tailroom(mbuf);
        if (!rte_pktmbuf_is_contiguous(mbuf) || packet_len > UINT16_MAX ||
            capacity > UINT16_MAX) {
            rte_pktmbuf_free(mbuf);
            continue;
        }

        struct wr_polled_packet *tracked = malloc(sizeof(*tracked));
        if (tracked == NULL) {
            rte_pktmbuf_free(mbuf);
            continue;
        }
        tracked->mbuf = mbuf;
        tracked->next = queue->outstanding;
        queue->outstanding = tracked;

        packets[output].data = rte_pktmbuf_mtod(mbuf, uint8_t *);
        packets[output].len = (uint16_t)packet_len;
        packets[output].capacity = (uint16_t)capacity;
        packets[output].opaque = (uintptr_t)mbuf;
        output++;
    }
    return output;
}

void wr_dpdk_release_packet(wr_dpdk_queue *queue, wr_packet_buffer *packet)
{
    if (packet == NULL) {
        return;
    }

    if (queue != NULL && packet->opaque != 0) {
        wr_release_tracked_packet(queue, (struct rte_mbuf *)packet->opaque);
    }
    packet->data = NULL;
    packet->len = 0;
    packet->capacity = 0;
    packet->opaque = 0;
}

int wr_dpdk_send_frame(wr_dpdk_queue *queue,
                       uint16_t queue_id,
                       const uint8_t *data,
                       size_t len,
                       char *error,
                       size_t error_len)
{
    if (queue == NULL || queue_id >= queue->queue_count || data == NULL || len == 0) {
        wr_error(error, error_len, "invalid frame or queue");
        return -EINVAL;
    }
    if (len > UINT16_MAX) {
        wr_error(error, error_len, "frame exceeds DPDK packet capacity");
        return -EMSGSIZE;
    }
    if (len > (size_t)queue->mtu + WR_ETHERNET_HEADER_LEN) {
        wr_error(error, error_len, "frame exceeds configured payload MTU");
        return -EMSGSIZE;
    }

    struct rte_mbuf *mbuf = rte_pktmbuf_alloc(queue->mbuf_pool);
    if (mbuf == NULL) {
        wr_errno_error(error, error_len, "rte_pktmbuf_alloc");
        return -rte_errno;
    }
    if (len > rte_pktmbuf_tailroom(mbuf)) {
        wr_error(error, error_len, "frame exceeds DPDK packet capacity");
        rte_pktmbuf_free(mbuf);
        return -EMSGSIZE;
    }

    uint8_t *destination = (uint8_t *)rte_pktmbuf_append(mbuf, (uint16_t)len);
    if (destination == NULL) {
        wr_error(error, error_len, "frame exceeds DPDK packet capacity");
        rte_pktmbuf_free(mbuf);
        return -EMSGSIZE;
    }
    memcpy(destination, data, len);

    uint16_t sent = rte_eth_tx_burst(queue->port_id, queue_id, &mbuf, 1);
    if (sent != 1) {
        wr_error(error, error_len, "rte_eth_tx_burst did not accept frame");
        rte_pktmbuf_free(mbuf);
        return -EAGAIN;
    }
    return 0;
}

int wr_dpdk_steer_shard(wr_dpdk_queue *queue,
                        uint32_t shard,
                        uint16_t queue_id,
                        char *error,
                        size_t error_len)
{
    if (queue == NULL || shard >= queue->shard_count || queue_id >= queue->queue_count ||
        queue->shard_width == 0 || queue->shard_width > sizeof(uint32_t)) {
        wr_error(error, error_len, "invalid shard flow configuration");
        return -EINVAL;
    }

    if (queue->flows[shard] != NULL) {
        struct rte_flow_error flow_error;
        rte_flow_destroy(queue->port_id, queue->flows[shard], &flow_error);
        queue->flows[shard] = NULL;
    }

    uint8_t value[sizeof(uint32_t)] = {0};
    uint8_t mask[sizeof(uint32_t)] = {0};
    for (uint16_t index = 0; index < queue->shard_width; index++) {
        uint16_t byte = sizeof(uint32_t) - queue->shard_width + index;
        value[byte] = (uint8_t)(shard >> (8 * (queue->shard_width - index - 1)));
        mask[byte] = 0xff;
    }

    struct rte_flow_item_raw raw_spec;
    struct rte_flow_item_raw raw_mask;
    memset(&raw_spec, 0, sizeof(raw_spec));
    memset(&raw_mask, 0, sizeof(raw_mask));
    raw_spec.offset = queue->shard_offset;
    raw_spec.length = queue->shard_width;
    raw_spec.pattern = value + sizeof(uint32_t) - queue->shard_width;
    raw_mask.length = queue->shard_width;
    raw_mask.pattern = mask + sizeof(uint32_t) - queue->shard_width;

    struct rte_flow_item pattern[] = {
        {.type = RTE_FLOW_ITEM_TYPE_RAW, .spec = &raw_spec, .mask = &raw_mask},
        {.type = RTE_FLOW_ITEM_TYPE_END},
    };
    struct rte_flow_action_queue queue_action = {.index = queue_id};
    struct rte_flow_action actions[] = {
        {.type = RTE_FLOW_ACTION_TYPE_QUEUE, .conf = &queue_action},
        {.type = RTE_FLOW_ACTION_TYPE_END},
    };
    struct rte_flow_attr attributes;
    memset(&attributes, 0, sizeof(attributes));
    attributes.ingress = 1;

    struct rte_flow_error flow_error;
    queue->flows[shard] = rte_flow_create(queue->port_id,
                                          &attributes,
                                          pattern,
                                          actions,
                                          &flow_error);
    if (queue->flows[shard] == NULL) {
        wr_error(error,
                 error_len,
                 flow_error.message == NULL ? "rte_flow_create failed" : flow_error.message);
        return -EINVAL;
    }
    return 0;
}
