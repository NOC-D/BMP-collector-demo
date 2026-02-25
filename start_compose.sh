#!/usr/bin/env bash
echo "writer_id_string: $(hostname)" >> pmbmpd.conf
sudo docker compose up -d