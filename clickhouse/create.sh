#!/usr/bin/env bash
set -e

clickhouse client -n <<-EOSQL

    CREATE TABLE IF NOT EXISTS bmp.bmp_kafka
    (
        seq                     UInt64,
        timestamp               DateTime64,
        timestamp_arrival       DateTime64,
        bmp_router              String,
        bmp_router_port         UInt16,
        writer_id               String,
        bmp_msg_type            String,
        log_type                String,
        is_loc                  UInt8,
        is_in                   UInt8,
        is_out                  UInt8,
        is_post                 UInt8,
        is_filtered             UInt8,
        bmp_rib_type            String,
        peer_ip                 String,
        peer_tcp_port           UInt16,
        peer_asn                UInt32,
        peer_type               UInt8,
        peer_type_str           String,
        bmp_peer_up_info_string String,
        afi                     UInt8,
        safi                    UInt8,
        ip_prefix               String,
        bgp_nexthop             String,
        as_path                 String,
        comms                   String,
        ecomms                  String,
        origin                  String,
        local_pref              UInt32,
        med                     UInt32,
        rd                      String,
        rd_origin               String,
        bgp_id                  String,
        mpls_label              String,
        as_path_id              String,
        aigp                    String,
        psid_li                 String,
        counter_type            UInt32,
        counter_type_str        String,
        counter_value           UInt64,
        reason_type             UInt8,
        reason_str              String, 
        local_port              UInt16,
        remote_port             UInt16,
        local_ip                String,
        bmp_init_info_sysdescr  String,
        bmp_init_info_sysname   String,
        bmp_term_info_reason    String
    )
        ENGINE = Kafka() SETTINGS
            kafka_broker_list = 'broker:9092',
            kafka_topic_list = 'bmp',
            kafka_group_name = 'clickhouse',
            kafka_format = 'JSONEachRow',
            kafka_skip_broken_messages = 1,
            kafka_thread_per_consumer = 0,
            kafka_num_consumers = 1,
            kafka_commit_on_select = true
        COMMENT 'This table consumes bmp data from kafka broker';

    CREATE TABLE IF NOT EXISTS bmp.bmp_stats
    (
        seq                     UInt64,
        timestamp               DateTime64,
        timestamp_arrival       DateTime64,
        bmp_router              String,
        bmp_router_port         UInt16,
        writer_id               String,
        bmp_msg_type            String,
        is_loc                  UInt8 DEFAULT 0,
        is_in                   UInt8 DEFAULT 0,
        is_out                  UInt8 DEFAULT 0,
        is_post                 UInt8 DEFAULT 0,
        is_filtered             UInt8  DEFAULT 0,
        bmp_rib_type            String DEFAULT '',
        peer_ip                 String DEFAULT '',
        peer_asn                UInt32 DEFAULT 0,
        peer_type               UInt8  DEFAULT 0,
        rd                      String DEFAULT '',
        rd_origin               String DEFAULT '',
        bgp_id                  String DEFAULT '',
        counter_type            UInt32 DEFAULT 0,
        counter_type_str        String DEFAULT '',
        counter_value           UInt64 DEFAULT 0
    )
        ENGINE = MergeTree()
            ORDER BY seq
            TTL toDateTime(timestamp_arrival) + INTERVAL 30 DAY DELETE
            COMMENT 'This table saves BMP statistic report messages (Mess type 1)';

    CREATE MATERIALIZED VIEW IF NOT EXISTS bmp.bmp_stats_mv
            TO bmp.bmp_stats
    AS
    SELECT 
        seq,
        timestamp,
        timestamp_arrival,
        bmp_router,
        bmp_router_port,
        writer_id,
        bmp_msg_type,
        is_loc,
        is_in,
        is_out,
        is_post,
        is_filtered,
        bmp_rib_type,
        peer_ip,
        peer_asn,
        peer_type,
        rd,
        rd_origin,
        bgp_id,
        counter_type,
        counter_type_str,
        counter_value
    FROM bmp.bmp_kafka
    WHERE bmp_msg_type = 'stats'
    COMMENT 'This MV forwards only BMP stats report messages into dedicated stats table';

    CREATE TABLE IF NOT EXISTS bmp.cur_bmp_peers
    (
        seq                     UInt64,
        timestamp               DateTime64,
        timestamp_arrival       DateTime64,
        bmp_router              String,
        bmp_router_port         UInt16,
        writer_id               String,
        bmp_msg_type            String,
        is_loc                  UInt8 DEFAULT 0, 
        is_in                   UInt8 DEFAULT 0,
        is_out                  UInt8 DEFAULT 0,
        is_post                 UInt8 DEFAULT 0,
        bmp_rib_type            String DEFAULT '',
        peer_ip                 String DEFAULT '',
        peer_asn                UInt32 DEFAULT 0,
        peer_type               UInt8 DEFAULT 0,
        peer_type_str           String DEFAULT '',
        bmp_peer_up_info_string String DEFAULT '',
        rd                      String DEFAULT '',
        rd_origin               String DEFAULT '',
        reason_type             UInt8 DEFAULT 0,
        reason_str              String DEFAULT '',
        bgp_id                  String DEFAULT '',
        local_port              UInt16 DEFAULT 0,
        remote_port             UInt16 DEFAULT 0,
        local_ip                String DEFAULT ''
    )
        ENGINE = ReplacingMergeTree(timestamp_arrival)
            ORDER BY (bmp_router, bmp_rib_type, peer_ip)
            COMMENT 'This table stores current peer state (up or down) messages (Mess types 2 and 3)';

    CREATE MATERIALIZED VIEW IF NOT EXISTS bmp.cur_bmp_peers_mv
            TO bmp.cur_bmp_peers
    AS
    SELECT
        seq,
        timestamp,
        timestamp_arrival,
        bmp_router,
        bmp_router_port,
        writer_id,
        bmp_msg_type,
        is_loc,
        is_in,
        is_out,
        is_post,
        bmp_rib_type,
        peer_ip,
        peer_asn,
        peer_type,
        peer_type_str,
        bmp_peer_up_info_string,
        rd,
        rd_origin,
        reason_type,
        reason_str, 
        bgp_id,
        local_port,
        remote_port,
        local_ip
    FROM bmp.bmp_kafka
    WHERE bmp_msg_type IN ('peer_up', 'peer_down')
    COMMENT 'This MV forwards only current peer state messages into dedicated table';

    CREATE TABLE IF NOT EXISTS bmp.cur_bmp_routers
    (
    seq                    UInt64,
    timestamp              DateTime64,
    timestamp_arrival      DateTime64,
    bmp_router             String,
    bmp_router_port        UInt16,
    writer_id              String,
    bmp_msg_type           String,
    bmp_init_info_sysdescr String DEFAULT '',
    bmp_init_info_sysname  String DEFAULT '',
    bmp_term_info_reason   String DEFAULT ''
    )
        ENGINE = ReplacingMergeTree(timestamp_arrival)
            ORDER BY (bmp_router)
            COMMENT 'This table stores current state of BMP sessions or the termination of old ones (Mess types 4 and 5)';

    CREATE MATERIALIZED VIEW IF NOT EXISTS bmp.cur_bmp_routers_mv
            TO bmp.cur_bmp_routers
    AS
    SELECT 
        seq,
        timestamp,
        timestamp_arrival,
        bmp_router,
        bmp_router_port,
        writer_id,
        bmp_msg_type,
        bmp_init_info_sysdescr,
        bmp_init_info_sysname,
        bmp_term_info_reason
    FROM bmp.bmp_kafka
    WHERE bmp_msg_type IN ('init', 'term')
    COMMENT 'This MV forwards only current BMP init or term messages into dedicated table';

    CREATE TABLE IF NOT EXISTS bmp.cur_bmp_routes
    (
        seq               UInt64,
        timestamp         DateTime64,
        timestamp_arrival DateTime64,
        bmp_router        String,
        bmp_router_port   UInt16,
        writer_id         String,
        bmp_msg_type      String,
        log_type          String DEFAULT '',
        is_loc            UInt8 DEFAULT 0,
        is_in             UInt8 DEFAULT 0,
        is_out            UInt8 DEFAULT 0,
        is_post           UInt8 DEFAULT 0,
        is_filtered       UInt8 DEFAULT 0,
        bmp_rib_type      String DEFAULT '',
        peer_ip           String DEFAULT '',
        peer_tcp_port     UInt16 DEFAULT 0,
        peer_asn          UInt32 DEFAULT 0,
        afi               UInt8 DEFAULT 0,
        safi              UInt8 DEFAULT 0,
        ip_prefix         String DEFAULT '',
        bgp_nexthop       String DEFAULT '',
        as_path           String DEFAULT '',
        comms             String DEFAULT '',
        ecomms            String DEFAULT '',
        origin            String DEFAULT '',
        local_pref        UInt32 DEFAULT 0,
        med               UInt32 DEFAULT 0,
        rd                String DEFAULT '',
        rd_origin         String DEFAULT '',
        mpls_label        String DEFAULT '',
        as_path_id        String DEFAULT '',
        aigp              String DEFAULT '',
        psid_li           String DEFAULT '' 
    )
        ENGINE = ReplacingMergeTree(timestamp_arrival)
            ORDER BY (bmp_router, ip_prefix, bmp_rib_type, peer_ip)
            COMMENT 'This table stores current state of the routers bgp tables (Mess type 0)';

    CREATE MATERIALIZED VIEW IF NOT EXISTS bmp.cur_bmp_routes_mv
            TO bmp.cur_bmp_routes
    AS
    SELECT
        seq,
        timestamp,
        timestamp_arrival,
        bmp_router,
        bmp_router_port,
        writer_id,
        bmp_msg_type,
        log_type,
        is_loc,
        is_in,
        is_out,
        is_post,
        is_filtered,
        bmp_rib_type,
        peer_ip,
        peer_tcp_port,
        peer_asn,
        afi,
        safi,
        ip_prefix,
        bgp_nexthop,
        as_path,
        comms,
        ecomms,
        origin,
        local_pref,
        med,
        rd,
        rd_origin,
        mpls_label,
        as_path_id,
        aigp,
        psid_li
    FROM bmp.bmp_kafka
    WHERE bmp_msg_type = 'route_monitor' and log_type != 'end-of-rib'
    COMMENT 'This MV forwards only current state of the routers bgp tables into dedicated table';

    CREATE TABLE IF NOT EXISTS bmp.his_bmp_peers
    (
        seq                     UInt64,
        timestamp               DateTime64,
        timestamp_arrival       DateTime64,
        bmp_router              String,
        bmp_router_port         UInt16,
        writer_id               String,
        bmp_msg_type            String,
        is_loc                  UInt8 DEFAULT 0, 
        is_in                   UInt8 DEFAULT 0,
        is_out                  UInt8 DEFAULT 0,
        is_post                 UInt8 DEFAULT 0,
        bmp_rib_type            String DEFAULT '',
        peer_ip                 String DEFAULT '',
        peer_asn                UInt32 DEFAULT 0,
        peer_type               UInt8 DEFAULT 0,
        peer_type_str           String DEFAULT '',
        bmp_peer_up_info_string String DEFAULT '',
        rd                      String DEFAULT '',
        rd_origin               String DEFAULT '',
        reason_type             UInt8 DEFAULT 0,
        reason_str              String DEFAULT '',
        bgp_id                  String DEFAULT '',
        local_port              UInt16 DEFAULT 0,
        remote_port             UInt16 DEFAULT 0,
        local_ip                String DEFAULT ''
    )
        ENGINE = MergeTree()
            ORDER BY timestamp_arrival
            TTL toDateTime(timestamp_arrival) + INTERVAL 30 DAY DELETE
            COMMENT 'This table stores historical peer state (up or down) messages (Mess types 2 and 3)';

    CREATE MATERIALIZED VIEW IF NOT EXISTS bmp.his_bmp_peers_mv
            TO bmp.his_bmp_peers
    AS
    SELECT
        seq,
        timestamp,
        timestamp_arrival,
        bmp_router,
        bmp_router_port,
        writer_id,
        bmp_msg_type,
        is_loc,
        is_in,
        is_out,
        is_post,
        bmp_rib_type,
        peer_ip,
        peer_asn,
        peer_type,
        peer_type_str,
        bmp_peer_up_info_string,
        rd,
        rd_origin,
        reason_type,
        reason_str, 
        bgp_id,
        local_port,
        remote_port,
        local_ip
    FROM bmp.bmp_kafka
    WHERE bmp_msg_type IN ('peer_up', 'peer_down')
    COMMENT 'This MV forwards only historical peer state messages into dedicated table';

    CREATE TABLE IF NOT EXISTS bmp.his_bmp_routers
    (
    seq                    UInt64,
    timestamp              DateTime64,
    timestamp_arrival      DateTime64,
    bmp_router             String,
    bmp_router_port        UInt16,
    writer_id              String,
    bmp_msg_type           String,
    bmp_init_info_sysdescr String DEFAULT '',
    bmp_init_info_sysname  String DEFAULT '',
    bmp_term_info_reason   String DEFAULT ''
    )
        ENGINE = MergeTree()
            ORDER BY timestamp_arrival
            COMMENT 'This table stores historical messages about new BMP sessions or the termination of old ones (Mess types 4 and 5)';

    CREATE MATERIALIZED VIEW IF NOT EXISTS bmp.his_bmp_routers_mv
            TO bmp.his_bmp_routers
    AS
    SELECT 
        seq,
        timestamp,
        timestamp_arrival,
        bmp_router,
        bmp_router_port,
        writer_id,
        bmp_msg_type,
        bmp_init_info_sysdescr,
        bmp_init_info_sysname,
        bmp_term_info_reason
    FROM bmp.bmp_kafka
    WHERE bmp_msg_type IN ('init', 'term')
    COMMENT 'This MV forwards only historical BMP init or term messages into dedicated table';

    CREATE TABLE IF NOT EXISTS bmp.his_bmp_routes
    (
        seq               UInt64,
        timestamp         DateTime64,
        timestamp_arrival DateTime64,
        bmp_router        String,
        bmp_router_port   UInt16,
        writer_id         String,
        bmp_msg_type      String,
        log_type          String DEFAULT '',
        is_loc            UInt8 DEFAULT 0,
        is_in             UInt8 DEFAULT 0,
        is_out            UInt8 DEFAULT 0,
        is_post           UInt8 DEFAULT 0,
        is_filtered       UInt8 DEFAULT 0,
        bmp_rib_type      String DEFAULT '',
        peer_ip           String DEFAULT '',
        peer_tcp_port     UInt16 DEFAULT 0,
        peer_asn          UInt32 DEFAULT 0,
        afi               UInt8 DEFAULT 0,
        safi              UInt8 DEFAULT 0,
        ip_prefix         String DEFAULT '',
        bgp_nexthop       String DEFAULT '',
        as_path           String DEFAULT '',
        comms             String DEFAULT '',
        ecomms            String DEFAULT '',
        origin            String DEFAULT '',
        local_pref        UInt32 DEFAULT 0,
        med               UInt32 DEFAULT 0,
        rd                String DEFAULT '',
        rd_origin         String DEFAULT '',
        mpls_label        String DEFAULT '',
        as_path_id        String DEFAULT '',
        aigp              String DEFAULT '',
        psid_li           String DEFAULT '' 
    )
        ENGINE = MergeTree()
            ORDER BY timestamp_arrival
            TTL toDateTime(timestamp_arrival) + INTERVAL 30 DAY DELETE
            COMMENT 'This table stores historical route monitoring messages (Mess type 0)';

    CREATE MATERIALIZED VIEW IF NOT EXISTS bmp.his_bmp_routes_mv 
            TO bmp.his_bmp_routes
    AS
    SELECT
        seq,
        timestamp,
        timestamp_arrival,
        bmp_router,
        bmp_router_port,
        writer_id,
        bmp_msg_type,
        log_type,
        is_loc,
        is_in,
        is_out,
        is_post,
        is_filtered,
        bmp_rib_type,
        peer_ip,
        peer_tcp_port,
        peer_asn,
        afi,
        safi,
        ip_prefix,
        bgp_nexthop,
        as_path,
        comms,
        ecomms,
        origin,
        local_pref,
        med,
        rd,
        rd_origin,
        mpls_label,
        as_path_id,
        aigp,
        psid_li
    FROM bmp.bmp_kafka
    WHERE bmp_msg_type = 'route_monitor' and log_type != 'end-of-rib'
    COMMENT 'This MV forwards only historical route monitor messages into dedicated table';

EOSQL