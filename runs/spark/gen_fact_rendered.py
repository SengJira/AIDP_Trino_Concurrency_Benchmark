"""Spark job: generate b_detail_ufdr_other_1 rows as Parquet on ObjectScale.

Rendered by tools/spark_load.py, which replaces [
 [
  "`l4_dw_throughput`",
  "bigint",
  "cast(floor(rand() * 50000000) AS bigint)"
 ],
 [
  "`l4_ul_throughput`",
  "bigint",
  "cast(floor(rand() * 10000000) AS bigint)"
 ],
 [
  "`begin_time`",
  "bigint",
  "hour_epoch + cast(floor(rand() * 3600) AS bigint)"
 ],
 [
  "`end_time`",
  "bigint",
  "hour_epoch + 3600 + cast(floor(rand() * 600) AS bigint)"
 ],
 [
  "`l4_dw_packets`",
  "bigint",
  "cast(floor(rand() * 200000) AS bigint)"
 ],
 [
  "`timestamp`",
  "bigint",
  "(cast(hour_epoch AS bigint) + cast(floor(rand() * 3600) AS bigint)) * 1000"
 ],
 [
  "`batch_no`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`ggsn_id`",
  "bigint",
  "cast(floor(rand() * 64) AS bigint)"
 ],
 [
  "`sgsn_id`",
  "bigint",
  "cast(floor(rand() * 64) AS bigint)"
 ],
 [
  "`begin_time_msel`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`end_time_msel`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`prot_category`",
  "bigint",
  "1 + cast(floor(rand() * 30) AS bigint)"
 ],
 [
  "`prot_type`",
  "bigint",
  "1 + cast(floor(rand() * 300) AS bigint)"
 ],
 [
  "`l7_carrier_prot`",
  "bigint",
  "cast(floor(rand() * 50) AS bigint)"
 ],
 [
  "`msisdn`",
  "string",
  "concat('976', lpad(cast(cast(floor(rand() * 100000000) AS bigint) AS string), 8, '0'))"
 ],
 [
  "`imsi`",
  "string",
  "concat('42899', lpad(cast(cast(floor(rand() * 10000000000) AS bigint) AS string), 10, '0'))"
 ],
 [
  "`imei`",
  "string",
  "concat(cast(35000000 + cast(floor(rand() * 100000) AS bigint) AS string), lpad(cast(cast(floor(rand() * 10000000) AS bigint) AS string), 7, '0'))"
 ],
 [
  "`roam_direction`",
  "bigint",
  "cast(floor(rand() * 3) AS bigint)"
 ],
 [
  "`ms_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`server_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`ms_port`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`server_port`",
  "bigint",
  "element_at(array(80, 443, 8080, 53, 5228, 1935), 1 + cast(floor(rand() * 6) AS int))"
 ],
 [
  "`apn`",
  "string",
  "element_at(array('internet', 'ims', 'mms', 'wap', 'iot.corp'), 1 + cast(floor(rand() * 5) AS int))"
 ],
 [
  "`sgsn_user_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`ggsn_user_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`mcc`",
  "string",
  "'428'"
 ],
 [
  "`mnc`",
  "string",
  "element_at(array('99', '88', '98', '91'), 1 + cast(floor(rand() * 4) AS int))"
 ],
 [
  "`rat`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`lac`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`rac`",
  "bigint",
  "cast(floor(rand() * 256) AS bigint)"
 ],
 [
  "`sac`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`ci`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`l4_type`",
  "bigint",
  "cast(floor(rand() * 3) AS bigint)"
 ],
 [
  "`l4_ul_goodput`",
  "bigint",
  "cast(floor(rand() * 5000000) AS bigint)"
 ],
 [
  "`l4_dw_goodput`",
  "bigint",
  "cast(floor(rand() * 40000000) AS bigint)"
 ],
 [
  "`l4_ul_packets`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`tcp_conn_states`",
  "bigint",
  "cast(floor(rand() * 8) AS bigint)"
 ],
 [
  "`tcp_conn_times`",
  "bigint",
  "cast(floor(rand() * 20) AS bigint)"
 ],
 [
  "`tcp_conn_2_failed_times`",
  "bigint",
  "cast(floor(rand() * 5) AS bigint)"
 ],
 [
  "`tcp_conn_3_failed_times`",
  "bigint",
  "cast(floor(rand() * 5) AS bigint)"
 ],
 [
  "`tac`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`eci`",
  "bigint",
  "cast(floor(rand() * 268435456) AS bigint)"
 ],
 [
  "`tcp_rtt_step1`",
  "bigint",
  "cast(floor(rand() * 500) AS bigint)"
 ],
 [
  "`tcp_ul_retrans_withpl`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`tcp_dw_retrans_withpl`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`tcp_ul_packages_withpl`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`tcp_dw_packages_withpl`",
  "bigint",
  "cast(floor(rand() * 200000) AS bigint)"
 ],
 [
  "`tcp_fst_syn_direction`",
  "bigint",
  "cast(floor(rand() * 2) AS bigint)"
 ],
 [
  "`ran_ne_id`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`ran_ne_user_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`tcp_rtt`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`tcp_ul_outofsequ`",
  "bigint",
  "cast(floor(rand() * 500) AS bigint)"
 ],
 [
  "`tcp_dw_outofsequ`",
  "bigint",
  "cast(floor(rand() * 500) AS bigint)"
 ],
 [
  "`tcp_win_size`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`interfaceid`",
  "bigint",
  "cast(floor(rand() * 20) AS bigint)"
 ],
 [
  "`homemcc`",
  "string",
  "'428'"
 ],
 [
  "`homemnc`",
  "string",
  "element_at(array('99', '88', '98', '91'), 1 + cast(floor(rand() * 4) AS int))"
 ],
 [
  "`host`",
  "string",
  "concat('h', cast(cast(floor(rand() * 20000) AS bigint) AS string), '.example.com')"
 ],
 [
  "`user_agent`",
  "string",
  "element_at(array('okhttp/4.9', 'Mozilla/5.0 (Linux; Android 13)', 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0)', 'Dalvik/2.1.0', 'curl/8.0'), 1 + cast(floor(rand() * 5) AS int))"
 ],
 [
  "`fst_uri`",
  "string",
  "concat('/api/v', cast(cast(floor(rand() * 5) AS bigint) AS string), '/r/', cast(cast(floor(rand() * 200000) AS bigint) AS string))"
 ],
 [
  "`layer1id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer2id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer3id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer4id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer5id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer6id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`ms_win_stat_total_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`ms_win_stat_small_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`ms_ack_to_1stget_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`server_ack_to_1stdata_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`avg_ul_rtt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`avg_dw_rtt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`ul_rtt_long_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dw_rtt_long_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ul_rtt_stat_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`dw_rtt_stat_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`user_probe_ul_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`server_probe_ul_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`server_probe_dw_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`user_probe_dw_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`charging_characteristics`",
  "string",
  "element_at(array('0800', '0400', '0A00'), 1 + cast(floor(rand() * 3) AS int))"
 ],
 [
  "`l7_ul_goodput_full_mss`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000000) AS bigint))"
 ],
 [
  "`datatrans_ul_duration`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 600000) AS bigint))"
 ],
 [
  "`l7_dw_goodput_full_mss`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 40000000) AS bigint))"
 ],
 [
  "`datatrans_dw_duration`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 600000) AS bigint))"
 ],
 [
  "`ul_smallpacket_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`dw_smallpacket_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`dl_serious_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dl_slight_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dl_flight_total_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`dl_flight_total_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`dl_max_flight_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`ul_serious_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ul_slight_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ul_flight_total_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ul_flight_total_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`ul_max_flight_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`user_dl_slight_out_of_order_packets`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`server_ul_slight_out_of_order_packets`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dl_continuous_retransmission_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`server_hungry_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`sv`",
  "string",
  "lpad(cast(cast(floor(rand() * 100) AS bigint) AS string), 2, '0')"
 ],
 [
  "`first_sai_cgi_ecgi`",
  "string",
  "concat('428-99-', cast(cast(floor(rand() * 268435456) AS bigint) AS string))"
 ],
 [
  "`first_rat`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`last_sai_cgi_ecgi`",
  "string",
  "concat('428-99-', cast(cast(floor(rand() * 268435456) AS bigint) AS string))"
 ],
 [
  "`last_rat`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`app_id`",
  "bigint",
  "1 + cast(floor(rand() * 10000) AS bigint)"
 ],
 [
  "`dns2syn`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`download_type`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10) AS bigint))"
 ],
 [
  "`file_size_catgory`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10) AS bigint))"
 ],
 [
  "`avg_ul_rtt_micro_sec`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`avg_dw_rtt_micro_sec`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`clienthello_counts`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 20) AS bigint))"
 ],
 [
  "`finish_counts`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 20) AS bigint))"
 ],
 [
  "`totaldelays_of_shakehands`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`bytesof_2drection_durhandshake`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`https_failcode`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 50) AS bigint))"
 ],
 [
  "`arp`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 16) AS bigint))"
 ],
 [
  "`traffic_class_neg`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 4) AS bigint))"
 ],
 [
  "`thp_neg`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 4) AS bigint))"
 ],
 [
  "`qci_neg`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10) AS bigint))"
 ],
 [
  "`avg_ul_interval`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`avg_dl_interval`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`avg_ul_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`avg_dl_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`max_ul_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`max_dl_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`min_ul_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`min_dl_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg1`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg2`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg3`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg4`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg1`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg2`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg3`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg4`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`ul_datatrans_segnum`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`dl_datatrans_segnum`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`avg_ul_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`avg_dl_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`total_tcp_rtt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`total_tcp_rtt_step1`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`encrypted_model_flag`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 2) AS bigint))"
 ],
 [
  "`first_ssl_ul_continuous_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`first_ssl_dl_continuous_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`get_fst_flag`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 2) AS bigint))"
 ],
 [
  "`get_fst_failed_code`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 50) AS bigint))"
 ],
 [
  "`get_fst_delay_msec`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`anchor_cell`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`s_nssai_sst`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 4) AS bigint))"
 ],
 [
  "`s_nssai_sd`",
  "string",
  "substr(lpad(hex(cast(floor(rand() * 16777216) AS bigint)), 8, '0'), 3)"
 ],
 [
  "`mme_sig_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`tcp_setup_rst_times`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`record_num`",
  "bigint",
  "cast(floor(rand() * 100) AS bigint)"
 ],
 [
  "`ott_trans_type1_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type2_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type3_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type4_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type5_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type6_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type7_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type8_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type0_req_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type0_succ_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type0_delay`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`ott_trans_type1_req_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type1_succ_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type1_delay`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`signaling_use_flag`",
  "bigint",
  "cast(floor(rand() * 2) AS bigint)"
 ],
 [
  "`sub_prot_type`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`enodeb_id`",
  "bigint",
  "cast(floor(rand() * 1048576) AS bigint)"
 ],
 [
  "`record_type`",
  "bigint",
  "cast(floor(rand() * 5) AS bigint)"
 ],
 [
  "`load_time`",
  "bigint",
  "hour_epoch + 3600 + cast(floor(rand() * 1800) AS bigint)"
 ]
] with the column list
translated from tools/generate_data.py (same names, types and value distributions).
Each Spark task writes exactly one file into one hour, so every file has a single
(year, month, day, hour) value and pyiceberg add_files can infer its partition.

Confs (spark.bench.*): out, start (YYYY-MM-DD), first.hour, hours, rows.per.hour,
files.per.hour, hours.per.chunk
"""
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

COLUMNS = [
 [
  "`l4_dw_throughput`",
  "bigint",
  "cast(floor(rand() * 50000000) AS bigint)"
 ],
 [
  "`l4_ul_throughput`",
  "bigint",
  "cast(floor(rand() * 10000000) AS bigint)"
 ],
 [
  "`begin_time`",
  "bigint",
  "hour_epoch + cast(floor(rand() * 3600) AS bigint)"
 ],
 [
  "`end_time`",
  "bigint",
  "hour_epoch + 3600 + cast(floor(rand() * 600) AS bigint)"
 ],
 [
  "`l4_dw_packets`",
  "bigint",
  "cast(floor(rand() * 200000) AS bigint)"
 ],
 [
  "`timestamp`",
  "bigint",
  "(cast(hour_epoch AS bigint) + cast(floor(rand() * 3600) AS bigint)) * 1000"
 ],
 [
  "`batch_no`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`ggsn_id`",
  "bigint",
  "cast(floor(rand() * 64) AS bigint)"
 ],
 [
  "`sgsn_id`",
  "bigint",
  "cast(floor(rand() * 64) AS bigint)"
 ],
 [
  "`begin_time_msel`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`end_time_msel`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`prot_category`",
  "bigint",
  "1 + cast(floor(rand() * 30) AS bigint)"
 ],
 [
  "`prot_type`",
  "bigint",
  "1 + cast(floor(rand() * 300) AS bigint)"
 ],
 [
  "`l7_carrier_prot`",
  "bigint",
  "cast(floor(rand() * 50) AS bigint)"
 ],
 [
  "`msisdn`",
  "string",
  "concat('976', lpad(cast(cast(floor(rand() * 100000000) AS bigint) AS string), 8, '0'))"
 ],
 [
  "`imsi`",
  "string",
  "concat('42899', lpad(cast(cast(floor(rand() * 10000000000) AS bigint) AS string), 10, '0'))"
 ],
 [
  "`imei`",
  "string",
  "concat(cast(35000000 + cast(floor(rand() * 100000) AS bigint) AS string), lpad(cast(cast(floor(rand() * 10000000) AS bigint) AS string), 7, '0'))"
 ],
 [
  "`roam_direction`",
  "bigint",
  "cast(floor(rand() * 3) AS bigint)"
 ],
 [
  "`ms_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`server_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`ms_port`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`server_port`",
  "bigint",
  "element_at(array(80, 443, 8080, 53, 5228, 1935), 1 + cast(floor(rand() * 6) AS int))"
 ],
 [
  "`apn`",
  "string",
  "element_at(array('internet', 'ims', 'mms', 'wap', 'iot.corp'), 1 + cast(floor(rand() * 5) AS int))"
 ],
 [
  "`sgsn_user_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`ggsn_user_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`mcc`",
  "string",
  "'428'"
 ],
 [
  "`mnc`",
  "string",
  "element_at(array('99', '88', '98', '91'), 1 + cast(floor(rand() * 4) AS int))"
 ],
 [
  "`rat`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`lac`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`rac`",
  "bigint",
  "cast(floor(rand() * 256) AS bigint)"
 ],
 [
  "`sac`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`ci`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`l4_type`",
  "bigint",
  "cast(floor(rand() * 3) AS bigint)"
 ],
 [
  "`l4_ul_goodput`",
  "bigint",
  "cast(floor(rand() * 5000000) AS bigint)"
 ],
 [
  "`l4_dw_goodput`",
  "bigint",
  "cast(floor(rand() * 40000000) AS bigint)"
 ],
 [
  "`l4_ul_packets`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`tcp_conn_states`",
  "bigint",
  "cast(floor(rand() * 8) AS bigint)"
 ],
 [
  "`tcp_conn_times`",
  "bigint",
  "cast(floor(rand() * 20) AS bigint)"
 ],
 [
  "`tcp_conn_2_failed_times`",
  "bigint",
  "cast(floor(rand() * 5) AS bigint)"
 ],
 [
  "`tcp_conn_3_failed_times`",
  "bigint",
  "cast(floor(rand() * 5) AS bigint)"
 ],
 [
  "`tac`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`eci`",
  "bigint",
  "cast(floor(rand() * 268435456) AS bigint)"
 ],
 [
  "`tcp_rtt_step1`",
  "bigint",
  "cast(floor(rand() * 500) AS bigint)"
 ],
 [
  "`tcp_ul_retrans_withpl`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`tcp_dw_retrans_withpl`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`tcp_ul_packages_withpl`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`tcp_dw_packages_withpl`",
  "bigint",
  "cast(floor(rand() * 200000) AS bigint)"
 ],
 [
  "`tcp_fst_syn_direction`",
  "bigint",
  "cast(floor(rand() * 2) AS bigint)"
 ],
 [
  "`ran_ne_id`",
  "bigint",
  "cast(floor(rand() * 100000) AS bigint)"
 ],
 [
  "`ran_ne_user_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`tcp_rtt`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`tcp_ul_outofsequ`",
  "bigint",
  "cast(floor(rand() * 500) AS bigint)"
 ],
 [
  "`tcp_dw_outofsequ`",
  "bigint",
  "cast(floor(rand() * 500) AS bigint)"
 ],
 [
  "`tcp_win_size`",
  "bigint",
  "cast(floor(rand() * 65536) AS bigint)"
 ],
 [
  "`interfaceid`",
  "bigint",
  "cast(floor(rand() * 20) AS bigint)"
 ],
 [
  "`homemcc`",
  "string",
  "'428'"
 ],
 [
  "`homemnc`",
  "string",
  "element_at(array('99', '88', '98', '91'), 1 + cast(floor(rand() * 4) AS int))"
 ],
 [
  "`host`",
  "string",
  "concat('h', cast(cast(floor(rand() * 20000) AS bigint) AS string), '.example.com')"
 ],
 [
  "`user_agent`",
  "string",
  "element_at(array('okhttp/4.9', 'Mozilla/5.0 (Linux; Android 13)', 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0)', 'Dalvik/2.1.0', 'curl/8.0'), 1 + cast(floor(rand() * 5) AS int))"
 ],
 [
  "`fst_uri`",
  "string",
  "concat('/api/v', cast(cast(floor(rand() * 5) AS bigint) AS string), '/r/', cast(cast(floor(rand() * 200000) AS bigint) AS string))"
 ],
 [
  "`layer1id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer2id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer3id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer4id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer5id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`layer6id`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`ms_win_stat_total_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`ms_win_stat_small_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`ms_ack_to_1stget_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`server_ack_to_1stdata_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`avg_ul_rtt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`avg_dw_rtt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`ul_rtt_long_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dw_rtt_long_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ul_rtt_stat_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`dw_rtt_stat_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`user_probe_ul_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`server_probe_ul_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`server_probe_dw_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`user_probe_dw_lost_pkt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`charging_characteristics`",
  "string",
  "element_at(array('0800', '0400', '0A00'), 1 + cast(floor(rand() * 3) AS int))"
 ],
 [
  "`l7_ul_goodput_full_mss`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000000) AS bigint))"
 ],
 [
  "`datatrans_ul_duration`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 600000) AS bigint))"
 ],
 [
  "`l7_dw_goodput_full_mss`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 40000000) AS bigint))"
 ],
 [
  "`datatrans_dw_duration`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 600000) AS bigint))"
 ],
 [
  "`ul_smallpacket_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`dw_smallpacket_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`dl_serious_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dl_slight_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dl_flight_total_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`dl_flight_total_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`dl_max_flight_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`ul_serious_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ul_slight_out_of_order_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ul_flight_total_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ul_flight_total_num`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`ul_max_flight_size`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`user_dl_slight_out_of_order_packets`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`server_ul_slight_out_of_order_packets`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`dl_continuous_retransmission_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`server_hungry_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`sv`",
  "string",
  "lpad(cast(cast(floor(rand() * 100) AS bigint) AS string), 2, '0')"
 ],
 [
  "`first_sai_cgi_ecgi`",
  "string",
  "concat('428-99-', cast(cast(floor(rand() * 268435456) AS bigint) AS string))"
 ],
 [
  "`first_rat`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`last_sai_cgi_ecgi`",
  "string",
  "concat('428-99-', cast(cast(floor(rand() * 268435456) AS bigint) AS string))"
 ],
 [
  "`last_rat`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`app_id`",
  "bigint",
  "1 + cast(floor(rand() * 10000) AS bigint)"
 ],
 [
  "`dns2syn`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`download_type`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10) AS bigint))"
 ],
 [
  "`file_size_catgory`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10) AS bigint))"
 ],
 [
  "`avg_ul_rtt_micro_sec`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`avg_dw_rtt_micro_sec`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000000) AS bigint))"
 ],
 [
  "`clienthello_counts`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 20) AS bigint))"
 ],
 [
  "`finish_counts`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 20) AS bigint))"
 ],
 [
  "`totaldelays_of_shakehands`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`bytesof_2drection_durhandshake`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`https_failcode`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 50) AS bigint))"
 ],
 [
  "`arp`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 16) AS bigint))"
 ],
 [
  "`traffic_class_neg`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 4) AS bigint))"
 ],
 [
  "`thp_neg`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 4) AS bigint))"
 ],
 [
  "`qci_neg`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10) AS bigint))"
 ],
 [
  "`avg_ul_interval`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`avg_dl_interval`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`avg_ul_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`avg_dl_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`max_ul_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`max_dl_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`min_ul_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`min_dl_jitter`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg1`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg2`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg3`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_ul_stg4`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg1`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg2`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg3`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`pkt_num_dl_stg4`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`ul_datatrans_segnum`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`dl_datatrans_segnum`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 1000) AS bigint))"
 ],
 [
  "`avg_ul_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`avg_dl_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`total_tcp_rtt`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`total_tcp_rtt_step1`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`encrypted_model_flag`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 2) AS bigint))"
 ],
 [
  "`first_ssl_ul_continuous_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`first_ssl_dl_continuous_trans_delay`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 5000) AS bigint))"
 ],
 [
  "`get_fst_flag`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 2) AS bigint))"
 ],
 [
  "`get_fst_failed_code`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 50) AS bigint))"
 ],
 [
  "`get_fst_delay_msec`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`anchor_cell`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 100000) AS bigint))"
 ],
 [
  "`s_nssai_sst`",
  "bigint",
  "if(rand() < 0.05, NULL, cast(floor(rand() * 4) AS bigint))"
 ],
 [
  "`s_nssai_sd`",
  "string",
  "substr(lpad(hex(cast(floor(rand() * 16777216) AS bigint)), 8, '0'), 3)"
 ],
 [
  "`mme_sig_ip`",
  "string",
  "concat(cast(10 + cast(floor(rand() * 200) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string), '.', cast(cast(floor(rand() * 256) AS bigint) AS string))"
 ],
 [
  "`tcp_setup_rst_times`",
  "bigint",
  "cast(floor(rand() * 10) AS bigint)"
 ],
 [
  "`record_num`",
  "bigint",
  "cast(floor(rand() * 100) AS bigint)"
 ],
 [
  "`ott_trans_type1_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type2_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type3_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type4_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type5_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type6_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type7_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type8_throughput`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000000) AS bigint))"
 ],
 [
  "`ott_trans_type0_req_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type0_succ_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type0_delay`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`ott_trans_type1_req_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type1_succ_num`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 100) AS bigint))"
 ],
 [
  "`ott_trans_type1_delay`",
  "bigint",
  "if(rand() < 0.1, NULL, cast(floor(rand() * 10000) AS bigint))"
 ],
 [
  "`signaling_use_flag`",
  "bigint",
  "cast(floor(rand() * 2) AS bigint)"
 ],
 [
  "`sub_prot_type`",
  "bigint",
  "cast(floor(rand() * 1000) AS bigint)"
 ],
 [
  "`enodeb_id`",
  "bigint",
  "cast(floor(rand() * 1048576) AS bigint)"
 ],
 [
  "`record_type`",
  "bigint",
  "cast(floor(rand() * 5) AS bigint)"
 ],
 [
  "`load_time`",
  "bigint",
  "hour_epoch + 3600 + cast(floor(rand() * 1800) AS bigint)"
 ]
]  # [(name, spark_type, spark_sql_expr using hour_epoch)]

spark = SparkSession.builder.getOrCreate()
conf = spark.conf
out = conf.get("spark.bench.out").rstrip("/")
start = conf.get("spark.bench.start")
first = int(conf.get("spark.bench.first.hour", "0"))
hours = int(conf.get("spark.bench.hours"))
rows = int(conf.get("spark.bench.rows.per.hour"))
files = int(conf.get("spark.bench.files.per.hour", "12"))
chunk = int(conf.get("spark.bench.hours.per.chunk", "24"))
if rows % files:
    raise SystemExit(f"rows.per.hour ({rows}) must be a multiple of files.per.hour ({files})")
spark.conf.set("spark.sql.session.timeZone", "UTC")
base = int(datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())

select = [f"cast({e} AS {t}) AS {n}" for n, t, e in COLUMNS]
select += [f"cast({p}(timestamp_seconds(hour_epoch)) AS int) AS {p}" for p in ("year", "month", "day", "hour")]
fs = spark._jvm.org.apache.hadoop.fs
hconf = spark._jsc.hadoopConfiguration()

t_all = time.time()
for h0 in range(first, first + hours, chunk):
    n = min(chunk, first + hours - h0)
    path = f"{out}/h{h0:05d}"
    p = fs.Path(path)
    p.getFileSystem(hconf).delete(p, True)  # re-running a chunk replaces it
    t0 = time.time()
    # range() splits ids evenly, so with rows % files == 0 each task covers one hour only
    df = spark.range(0, n * rows, numPartitions=n * files)
    df = df.withColumn("hour_epoch", F.lit(base + h0 * 3600).cast("bigint") + F.floor(F.col("id") / rows) * 3600)
    df = df.selectExpr(*select)
    for c in ("year", "month", "day", "hour"):
        df = df.withColumn(f"p_{c}", F.col(c))
    df.write.mode("overwrite").partitionBy("p_year", "p_month", "p_day", "p_hour").parquet(path)
    print(f"[bench] hours {h0}..{h0 + n - 1} ({n * rows:,} rows) written in {time.time() - t0:,.0f}s -> {path}", flush=True)
print(f"[bench] done: {hours} hours in {time.time() - t_all:,.0f}s", flush=True)
spark.stop()
