#! /usr/bin/env bash

cd .docker/

docker build --network host -t mrkatebzadeh/cross-aarch64:v0.1 -f aarch64.dockerfile .
docker build --network host -t mrkatebzadeh/cross-x86_64:v0.1 -f x86_64.dockerfile .
