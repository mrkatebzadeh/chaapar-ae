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

#ifndef CHAAPAR_WAVERUNNER_DPDK_H
#define CHAAPAR_WAVERUNNER_DPDK_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    int eal_argc;
    const char *const *eal_argv;
    uint16_t port_id;
    uint16_t rx_queue;
    uint16_t tx_queue;
    uint16_t queue_count;
    uint16_t rx_desc;
    uint16_t tx_desc;
    uint32_t mbuf_count;
    uint32_t mbuf_cache_size;
    uint16_t mtu;
    uint16_t shard_offset;
    uint16_t shard_width;
    uint16_t shard_count;
} wr_dpdk_config;

typedef struct {
    uint8_t *data;
    uint16_t len;
    uint16_t capacity;
    uintptr_t opaque;
} wr_packet_buffer;

typedef struct wr_dpdk_queue wr_dpdk_queue;

int wr_dpdk_init(const wr_dpdk_config *config,
                 wr_dpdk_queue **out,
                 char *error,
                 size_t error_len);
void wr_dpdk_close(wr_dpdk_queue *queue);
int wr_dpdk_get_mac(wr_dpdk_queue *queue, uint8_t mac[6]);
size_t wr_dpdk_poll_queue(wr_dpdk_queue *queue,
                          uint16_t queue_id,
                          wr_packet_buffer *packets,
                          size_t packet_capacity);
void wr_dpdk_release_packet(wr_dpdk_queue *queue, wr_packet_buffer *packet);
int wr_dpdk_send_frame(wr_dpdk_queue *queue,
                       uint16_t queue_id,
                       const uint8_t *data,
                       size_t len,
                       char *error,
                       size_t error_len);
int wr_dpdk_steer_shard(wr_dpdk_queue *queue,
                        uint32_t shard,
                        uint16_t queue_id,
                        char *error,
                        size_t error_len);

#ifdef __cplusplus
}
#endif

#endif
