#define _GNU_SOURCE
#include "fd_bam_tile_private.h"
#include "../keyguard/fd_keyload.h"
#include "../fd_txn_m.h"
#include "../../flamenco/gossip/fd_gossip_message.h"
#include "../../waltz/h2/fd_h2_conn.h"
#include "../waker/fd_waker.h"
#include "../../ballet/hex/fd_hex.h"
#include "../../tango/fseq/fd_fseq.h"
#include "../../util/pod/fd_pod_format.h"
#include "../../util/net/fd_ip4.h"

#include <errno.h>
#include <ctype.h> /* isspace */
#include <limits.h> /* LONG_MIN, USHRT_MAX */
#include <stdio.h> /* snprintf */
#include <fcntl.h> /* open, F_SETFL, O_NONBLOCK for generated seccomp */
#include <unistd.h> /* close */
#include <sys/mman.h> /* PROT_READ (seccomp) */
#include <sys/uio.h> /* writev */
#include <netinet/in.h> /* AF_INET */
#include <netinet/tcp.h> /* TCP_FASTOPEN_CONNECT (seccomp) */
#include "../../discof/replay/fd_replay_tile.h"

#include <linux/futex.h>
#include "generated/fd_bam_tile_seccomp.h"

#define FD_BAM_HEAP_USAGE_REFRESH_NS ((long)1e9)
#define FD_BAM_HTTP_PORT             ((ushort)50055U)
#define FD_BAM_HTTPS_PORT            ((ushort)50056U)
#define STEM_BURST FD_BAM_STEM_BURST

static ulong
scratch_align( void ) {
  return fd_ulong_max( fd_ulong_max( fd_ulong_max( fd_ulong_max( alignof(fd_bam_tile_t),
                                                                   fd_grpc_client_align() ),
                                                    fd_bam_registry_probe_align() ),
                                      bam_pending_txn_align() ),
                       alignof(fd_bam_decoded_multi_batch_t) );
}

static ulong
scratch_footprint( fd_topo_tile_t const * tile ) {
  ulong pending_max = FD_BAM_VERIFY_OUT_DEPTH;
  ulong l = FD_LAYOUT_INIT;
  l = FD_LAYOUT_APPEND( l, alignof(fd_bam_tile_t), sizeof(fd_bam_tile_t)                        );
  l = FD_LAYOUT_APPEND( l, fd_grpc_client_align(),    fd_grpc_client_footprint( tile->bam.buf_sz ) );
  l = FD_LAYOUT_APPEND( l, fd_bam_registry_probe_align(), fd_bam_registry_probe_footprint()         );
  l = FD_LAYOUT_APPEND( l, bam_pending_txn_align(),   bam_pending_txn_footprint( pending_max )        );
  l = FD_LAYOUT_APPEND( l, alignof(fd_bam_decoded_multi_batch_t), sizeof(fd_bam_decoded_multi_batch_t)       );
  return FD_LAYOUT_FINI( l, scratch_align() );
}

void
fd_bam_try_emit_slot_ingress_timing_summary( fd_bam_tile_t *                ctx,
                                             fd_bam_slot_ingress_timing_t * entry,
                                             ulong                          current_leader_slot ) {
  if( FD_LIKELY( !ctx->dump_bam_mode || entry->summary_emitted ) ) return;
  long first_rx_minus_slot_end_ns =
      ( entry->first_rx_ts_ns && entry->slot_end_ns )
      ? entry->first_rx_ts_ns - entry->slot_end_ns
      : 0L;

  FD_LOG_NOTICE(( "BAM ingress vs Firedancer slot summary: max_schedule_slot=%lu first_rx_ns=%ld first_rx_minus_slot_end_ns=%ld first_rx_after_slot_end=%u txns_before_slot_end=%lu txns_after_slot_end=%lu txns_unknown_slot_end=%lu current_leader_slot=%lu",
                  entry->slot,
                  entry->first_rx_ts_ns,
                  first_rx_minus_slot_end_ns,
                  (uint)entry->first_rx_after_slot_end,
                  (ulong)entry->txn_before_slot_end,
                  (ulong)entry->txn_after_slot_end,
                  (ulong)entry->txn_unknown_slot_end,
                  current_leader_slot ));
  entry->summary_emitted = 1U;
}

static inline void
metrics_write( fd_bam_tile_t * ctx ) {
  fd_grpc_client_metrics_t const * grpc_metrics = ctx->grpc_metrics;
  fd_plugin_bam_update_status_t status = fd_bam_client_status( ctx );
  long now_ns = fd_log_wallclock();
  ulong current_slot_first_ingress_state_idx = FD_METRICS_ENUM_BAM_LEADER_SLOT_FIRST_INGRESS_STATE_V_NO_INGRESS_IDX;
  ulong leader_slot = ctx->bam_leader_state.slot;
  fd_bam_slot_ingress_timing_t const * entry =
      leader_slot==ULONG_MAX ? NULL : fd_bam_slot_ingress_timing_query_const( ctx, leader_slot );
  if( FD_LIKELY( entry && entry->first_rx_ts_ns ) ) {
    long slot_end_ns = entry->slot_end_ns ? entry->slot_end_ns : ctx->bam_leader_state.slot_end_ns;
    current_slot_first_ingress_state_idx = FD_METRICS_ENUM_BAM_LEADER_SLOT_FIRST_INGRESS_STATE_V_SLOT_END_UNKNOWN_IDX;
    if( FD_LIKELY( slot_end_ns ) ) {
      long delta = entry->first_rx_ts_ns - slot_end_ns;
      current_slot_first_ingress_state_idx =
          delta<0L ? FD_METRICS_ENUM_BAM_LEADER_SLOT_FIRST_INGRESS_STATE_V_BEFORE_END_IDX
                   : FD_METRICS_ENUM_BAM_LEADER_SLOT_FIRST_INGRESS_STATE_V_AFTER_END_IDX;
    }
  }
  FD_MCNT_SET(       BAM, TXN_PUBLISHED,                         ctx->metrics.transaction_published_cnt );
  FD_MCNT_SET(       BAM, ATOMIC_BATCH_PUBLISHED,                ctx->metrics.atomic_batch_published_cnt );
  /* Results lost to overruns of the unreliable result links also count. */
  ulong dropped_cnt = ctx->metrics.feedback_results_dropped_cnt;
  ulong const result_in_idx[ 2 ] = { ctx->motor_bam_in_idx, ctx->pack_bam_result_in_idx };
  for( ulong i=0UL; i<2UL; i++ ) {
    ulong in_idx = result_in_idx[ i ];
    if( FD_UNLIKELY( in_idx>=fd_metrics_base_tl[ 0 ] ) ) continue;
    volatile ulong const * link = fd_metrics_link_in( fd_metrics_base_tl, in_idx );
    dropped_cnt += link[ FD_METRICS_COUNTER_LINK_FRAG_POLLING_OVERRUN_OFF ] + link[ FD_METRICS_COUNTER_LINK_FRAG_READING_OVERRUN_OFF ];
  }
  FD_MCNT_SET(       BAM, FEEDBACK_RESULT_DROPPED,               dropped_cnt );
  FD_MCNT_SET(       BAM, INGRESS_PKT_OVERSIZE_REJECTED,         ctx->metrics.ingress_packet_oversize_cnt );
  FD_MCNT_SET(       BAM, KEEPALIVE_ACKED,                       ctx->metrics.keepalive_acks_cnt );
  FD_MCNT_SET(       BAM, BUILDER_HEARTBEAT_DECODED,             ctx->metrics.builder_heartbeats_decoded_cnt );
  FD_MCNT_SET(       BAM, HEALTHY_CONNECTED,                     ctx->metrics.healthy_connects_cnt );
  FD_MCNT_SET(       BAM, HEALTHY_DISCONNECTED,                  ctx->metrics.healthy_disconnects_cnt );
  FD_MCNT_SET(       BAM, GRPC_STREAM_CHUNK_TX,                  grpc_metrics->stream_chunks_tx_cnt );
  FD_MCNT_SET(       BAM, GRPC_STREAM_CHUNK_TX_BYTES,            grpc_metrics->stream_chunks_tx_bytes );
  FD_MCNT_SET(       BAM, GRPC_STREAM_CHUNK_RX,                  grpc_metrics->stream_chunks_rx_cnt );
  FD_MCNT_SET(       BAM, GRPC_STREAM_CHUNK_RX_BYTES,            grpc_metrics->stream_chunks_rx_bytes );
  FD_MCNT_SET(       BAM, GRPC_REQUEST_SENT,                     grpc_metrics->requests_sent );
  FD_MCNT_ENUM_COPY( BAM, CLIENT_FAILED,                         ctx->metrics.failure_cnt );
  FD_MCNT_SET(       BAM, INGRESS_MULTI_MESSAGE_RECEIVED,        ctx->metrics.ingress_multi_message_received_cnt );
  FD_MCNT_SET(       BAM, INGRESS_BATCH_COMMIT_ATTEMPTED,        ctx->metrics.ingress_batch_commit_attempt_cnt );
  FD_MCNT_SET(       BAM, INGRESS_BATCH_PUBLISHED,               ctx->metrics.ingress_batch_published_cnt );
  FD_MCNT_SET(       BAM, TXN_BACKPRESSURE_REJECTED,             ctx->metrics.transaction_rejected_backpressure_cnt );
  FD_MCNT_ENUM_COPY( BAM, INGRESS_BATCH_REJECTED,                ctx->metrics.ingress_batch_rejected_cnt );
  FD_MCNT_ENUM_COPY( BAM, INGRESS_MESSAGE_REJECTED,              ctx->metrics.ingress_message_rejected_cnt );
  FD_MCNT_ENUM_COPY( BAM, OUTBOUND_ENQUEUE_ATTEMPTED,            ctx->metrics.outbound_enqueue_outcome_cnt );
  FD_MCNT_ENUM_COPY( BAM, STREAM_TRANSITIONED,                   ctx->metrics.stream_transition_cnt );
  FD_MCNT_ENUM_COPY( BAM, LEADER_PENDING_DROPPED,                ctx->metrics.leader_pending_dropped_cnt );
  FD_MCNT_ENUM_COPY( BAM, LEADER_STATE_SUPPRESSED,               ctx->metrics.leader_state_suppressed_cnt );
  FD_MCNT_SET(       BAM, LEADER_PENDING_REPLACED,               ctx->metrics.leader_pending_replaced_cnt );
  FD_MCNT_ENUM_COPY( BAM, SLOT_INGRESS_RETIRED,                  ctx->metrics.slot_ingress_result_cnt );
  FD_MCNT_ENUM_COPY( BAM, SLOT_INGRESS_TXN_RX,                   ctx->metrics.slot_ingress_transactions_cnt );
  FD_MCNT_ENUM_COPY( BAM, HEALTHY_LEADER_SLOT_ENDED,             ctx->metrics.healthy_leader_slot_result_cnt );
  FD_MCNT_ENUM_COPY( BAM, SCHEDULER_PONG_SEND_ATTEMPTED,         ctx->metrics.scheduler_pong_send_outcome_cnt );

  FD_MGAUGE_SET(     BAM, LAST_KEEPALIVE_RTT_NANOS,              (ulong)ctx->rtt->latest_rtt );
  FD_MGAUGE_SET(     BAM, KEEPALIVE_RTT_SMOOTHED_NANOS,          (ulong)ctx->rtt->smoothed_rtt );
  FD_MGAUGE_SET(     BAM, KEEPALIVE_RTT_DEVIATION_NANOS,         (ulong)ctx->rtt->var_rtt );
  FD_MGAUGE_SET(     BAM, IS_KEEPALIVE_RTT_VALID,                (ulong)ctx->rtt->is_rtt_valid );
  FD_MGAUGE_SET(     BAM, FEEDBACK_RESULT_PENDING,               (ulong)ctx->feedback_queue_depth );
  FD_MGAUGE_SET(     BAM, TXN_PENDING,                           bam_pending_txn_cnt( ctx->pending_txns ) );
  FD_MGAUGE_SET(     BAM, IS_ENABLED,                            (ulong)ctx->enabled );
  FD_MGAUGE_SET(     BAM, IS_HEALTHY,                            (ulong)( status==FD_PLUGIN_MSG_BAM_UPDATE_STATUS_CONNECTED_HEALTHY ) );
  FD_MGAUGE_SET(     BAM, IS_STREAM_LIVE,                        (ulong)ctx->bam_stream_live );
  /* stream_active_cnt[1] counts client-initiated streams that are not
     closed. */
  FD_MGAUGE_SET(     BAM, GRPC_STREAM_OPEN,                      (ulong)fd_grpc_client_h2_conn( ctx->grpc_client )->stream_active_cnt[ 1 ] );
  FD_MGAUGE_SET(     BAM, LEADER_STATE_SLOT,                     ctx->bam_leader_state.slot==ULONG_MAX ? 0UL : ctx->bam_leader_state.slot );
  FD_MGAUGE_SET(     BAM, LEADER_STATE_TICK,                     (ulong)ctx->bam_leader_state.tick );
  FD_MGAUGE_SET(     BAM, LEADER_STATE_SLOT_END_TIME,            ctx->bam_leader_state.slot_end_ns>0L ? (ulong)ctx->bam_leader_state.slot_end_ns : 0UL );
  FD_MGAUGE_SET(     BAM, LEADER_SLOT_FIRST_INGRESS_STATE,       current_slot_first_ingress_state_idx );
  FD_MHIST_COPY(     BAM, BUILDER_HEARTBEAT_ARRIVAL_DELAY_NANOS, ctx->metrics.builder_heartbeat_arrival_delta_nanos );
  FD_MHIST_COPY(     BAM, SCHEDULER_PONG_SEND_DURATION_NANOS,    ctx->metrics.scheduler_pong_send_nanos );

  fd_bam_registry_t const * reg = &ctx->registry;
  int dialed = reg->on && reg->have_dial;
  FD_MGAUGE_SET(       BAM, IS_REGISTRY_ENABLED,                 (ulong)reg->on );
  FD_MCNT_ENUM_COPY(   BAM, REGISTRY_LIST_FETCHED,               reg->fetch_cnt );
  FD_MGAUGE_SET(       BAM, REGISTRY_NODE_COUNT,                 reg->node_cnt );
  FD_MCNT_ENUM_COPY(   BAM, REGISTRY_PROBE_ROUND_ENDED,          reg->round_cnt );
  FD_MGAUGE_ENUM_COPY( BAM, LAST_REGISTRY_PROBE_NODE_COUNT,      reg->last_round );
  FD_MCNT_SET(         BAM, REGISTRY_PROBE_CERT_REJECTED,        reg->probe_cert_cnt );
  FD_MCNT_SET(         BAM, REGISTRY_NODE_SELECTED,              reg->select_cnt );
  FD_MGAUGE_SET(       BAM, REGISTRY_SELECTED_IP,                dialed ? (ulong)fd_uint_bswap( reg->dial_ip4 ) : 0UL );
  FD_MGAUGE_SET(       BAM, REGISTRY_SELECTED_PORT,              dialed ? (ulong)reg->dial_port : 0UL );
  FD_MGAUGE_SET(       BAM, REGISTRY_SELECTED_RTT_NANOS,         dialed ? reg->dial_rtt_us*1000UL : 0UL );

  /* Gauges keep their value, so the workspace scan runs at most once per refresh interval. */
  if( FD_UNLIKELY( !ctx->heap_usage_last_update_ns ||
                   now_ns - ctx->heap_usage_last_update_ns >= FD_BAM_HEAP_USAGE_REFRESH_NS ) ) {
    fd_wksp_usage_t usage[1];
    ulong const free_tag = 0UL;
    if( FD_UNLIKELY( !fd_wksp_usage( ctx->heap_wksp, &free_tag, 1UL, usage ) ) ) FD_LOG_ERR(( "fd_wksp_usage failed" )); /* unreachable */
    FD_MGAUGE_SET( BAM, HEAP_CAPACITY_BYTES,       usage->total_sz );
    FD_MGAUGE_SET( BAM, HEAP_FREE_BYTES, usage->free_sz  );
    ctx->heap_usage_last_update_ns = now_ns;
  }
}

static inline void
fd_bam_out_publish( fd_stem_context_t * stem,
                    fd_bam_out_ctx_t *  out,
                    ulong               sig,
                    ulong               sz ) {
  fd_stem_publish( stem, out->idx, sig, out->chunk, sz, 0UL, 0UL, fd_frag_meta_ts_comp( fd_tickcount() ) );
  out->chunk = fd_dcache_compact_next( out->chunk, sz, out->chunk0, out->wmark );
}

static inline _Bool
fd_bam_out_has_credit( fd_stem_context_t const * stem,
                       fd_bam_out_ctx_t const * out ) {
  if( FD_UNLIKELY( !out->mem ) ) return 1;
  if( FD_UNLIKELY( !stem ) ) return 0;
  return !stem->out_reliable[ out->idx ] ||
         stem->cr_avail[ out->idx ]>=stem->cr_decrement_amount;
}

// Updates ContactInfo to BAM or default TPU based on use_bam. Returns true when a gossip update was published.
_Bool
fd_bam_gossip_update( fd_bam_tile_t *    ctx,
                      fd_stem_context_t * stem,
                      _Bool               use_bam ) {
  fd_bam_contact_update_state_t desired_applied = use_bam
    ? FD_BAM_CONTACT_UPDATE_STATE_APPLIED_BAM
    : FD_BAM_CONTACT_UPDATE_STATE_APPLIED_DEFAULT;
  fd_bam_contact_update_state_t desired_pending = use_bam
    ? FD_BAM_CONTACT_UPDATE_STATE_PENDING_BAM
    : FD_BAM_CONTACT_UPDATE_STATE_PENDING_DEFAULT;
  if( FD_UNLIKELY( !fd_bam_out_has_credit( stem, &ctx->gossip_out ) ) ) goto defer;
  /* https://github.com/solana-foundation/solana-validator-client-ids/pull/10 */
  ushort desired_client_id = use_bam ? FD_GOSSIP_CONTACT_INFO_CLIENT_FIRE_BAM : FD_GOSSIP_CONTACT_INFO_CLIENT_FIREDANCER;

  _Bool have_default_tpu = !!( ctx->default_tpu.addr     &&
                               ctx->default_tpu.port     &&
                               ctx->default_tpu_fwd.addr &&
                               ctx->default_tpu_fwd.port );
  if( FD_UNLIKELY( !have_default_tpu &&
                   ctx->configured_default_tpu.addr &&
                   ctx->configured_default_tpu.port ) ) {
    ctx->default_tpu     = ctx->configured_default_tpu;
    ctx->default_tpu_fwd = ctx->configured_default_tpu;
    have_default_tpu     = true;
    FD_LOG_NOTICE(( "Using configured default TPU addresses: tpu=" FD_IP4_ADDR_FMT ":%hu fwd=" FD_IP4_ADDR_FMT ":%hu.",
                    FD_IP4_ADDR_FMT_ARGS( ctx->default_tpu.addr ),
                    fd_ushort_bswap( ctx->default_tpu.port ),
                    FD_IP4_ADDR_FMT_ARGS( ctx->default_tpu_fwd.addr ),
                    fd_ushort_bswap( ctx->default_tpu_fwd.port ) ));
  }

  if( FD_LIKELY( ctx->tpu_update_state       == desired_applied &&
                 ctx->client_id_update_state == desired_applied ) ) goto publish;
  if( FD_UNLIKELY( !use_bam && !have_default_tpu ) ) goto defer;
  ctx->tpu_update_state       = desired_applied;
  ctx->client_id_update_state = desired_applied;

publish:
  if( FD_UNLIKELY( !ctx->gossip_out.mem ) ) {
    ctx->bam_gossip_handoff_pending = 0U;
    return 0;
  }
  fd_ip4_port_t gossip_tpu     = use_bam ? ctx->bam_tpu     : ctx->default_tpu;
  fd_ip4_port_t gossip_tpu_fwd = use_bam ? ctx->bam_tpu_fwd : ctx->default_tpu_fwd;
  ushort gossip_tpu_port     = fd_ushort_bswap( gossip_tpu.port );
  ushort gossip_tpu_fwd_port = fd_ushort_bswap( gossip_tpu_fwd.port );
  if( FD_UNLIKELY( !gossip_tpu.addr || !gossip_tpu.port || gossip_tpu_port>(ushort)(USHRT_MAX-6U) ||
                   !gossip_tpu_fwd.addr || !gossip_tpu_fwd.port || gossip_tpu_fwd_port>(ushort)(USHRT_MAX-6U) ) ) {
    FD_LOG_WARNING(( "Refusing to publish %s contact with invalid QUIC base ports: tpu=" FD_IP4_ADDR_FMT ":%hu fwd=" FD_IP4_ADDR_FMT ":%hu",
                     use_bam ? "BAM" : "default",
                     FD_IP4_ADDR_FMT_ARGS( gossip_tpu.addr ),
                     gossip_tpu_port,
                     FD_IP4_ADDR_FMT_ARGS( gossip_tpu_fwd.addr ),
                     gossip_tpu_fwd_port ));
    goto defer;
  }

  /* The gossip tile consumes these messages and mutates its local contact-info state. */
  fd_bam_contact_update_t * msg = fd_chunk_to_laddr( ctx->gossip_out.mem, ctx->gossip_out.chunk );
  msg->tpu               = gossip_tpu;
  msg->tpu_fwd           = gossip_tpu_fwd;
  msg->version_client_id = desired_client_id;

  ctx->bam_gossip_handoff_pending = use_bam && ctx->bam_gossip_signed_fseq;
  if( FD_UNLIKELY( ctx->bam_gossip_handoff_pending ) ) ctx->bam_gossip_handoff_target = fd_seq_inc( stem->seqs[ ctx->gossip_out.idx ], 1UL );
  fd_bam_out_publish( stem, &ctx->gossip_out, FD_BAM_STEM_SIG_GOSSIP_UPDATE, sizeof(fd_bam_contact_update_t) );
  return 1;

defer:
  ctx->tpu_update_state           = desired_pending;
  ctx->client_id_update_state     = desired_pending;
  ctx->bam_gossip_handoff_pending = 0U;
  return 0;
}

int
fd_bam_shred_update( fd_bam_tile_t *    ctx,
                     fd_stem_context_t * stem,
                     _Bool               use_bam ) {
  uchar desired_cnt = use_bam ? ctx->bam_shred_sock_cnt : 0U;
  if( FD_LIKELY( ctx->published_shred_sock_cnt == desired_cnt &&
                 0==memcmp( ctx->published_shred_sock, ctx->bam_shred_sock, desired_cnt * sizeof(fd_ip4_port_t) ) ) ) {
    return 1;
  }

  if( FD_UNLIKELY( !fd_bam_out_has_credit( stem, &ctx->shred_out ) ) ) return 0;

  ctx->published_shred_sock_cnt = desired_cnt;
  fd_memcpy( ctx->published_shred_sock, ctx->bam_shred_sock, desired_cnt * sizeof(fd_ip4_port_t) );

  FD_LOG_NOTICE(( "Publishing BAM shred receivers active=%u count=%u", (uint)use_bam, (uint)desired_cnt ));

  if( FD_UNLIKELY( !ctx->shred_out.mem ) ) return 1;

  fd_bam_shred_update_t * msg = fd_chunk_to_laddr( ctx->shred_out.mem, ctx->shred_out.chunk );
  msg->shred_sock_cnt = desired_cnt;
  fd_memcpy( msg->shred_sock, ctx->bam_shred_sock, desired_cnt * sizeof(fd_ip4_port_t) );

  fd_bam_out_publish( stem, &ctx->shred_out, FD_BAM_STEM_SIG_SHRED_UPDATE, sizeof(fd_bam_shred_update_t) );
  return 1;
}

static inline void
fd_bam_tile_begin_ownership_generation( fd_bam_tile_t * ctx,
                                        _Bool           forget_feedback ) {
  ctx->ownership_gen++;
  if( FD_UNLIKELY( !ctx->ownership_gen ) ) ctx->ownership_gen++;
  ctx->ownership_gen_retired = 1U;

  bam_pending_txn_remove_all( ctx->pending_txns );
  if( FD_UNLIKELY( forget_feedback && ctx->feedback_queue_depth ) ) {
    ctx->metrics.feedback_results_dropped_cnt += (ulong)ctx->feedback_queue_depth;
    ctx->bam_results_head     = ctx->bam_results_tail;
    ctx->feedback_queue_depth = 0U;
  }

  ctx->bam_tpu            = (fd_ip4_port_t){0};
  ctx->bam_tpu_fwd        = (fd_ip4_port_t){0};
  ctx->bam_shred_sock_cnt = 0U;
  fd_memset( ctx->bam_shred_sock, 0, sizeof(ctx->bam_shred_sock) );

  /* The low bit remains set until pack has purged pending old work. */
  if( FD_LIKELY( ctx->bam_gen_fseq ) ) fd_fseq_update( ctx->bam_gen_fseq, ((ulong)ctx->ownership_gen<<1) | 1UL );
}

void
fd_bam_publish_active_state( fd_bam_tile_t *    ctx,
                             fd_stem_context_t * stem,
                             _Bool               bam_active ) {
  _Bool use_bam_contact = bam_active && fd_bam_has_effective_contact( ctx );
  _Bool prev_bam_active = ctx->bam_status_fseq &&
                          fd_fseq_query( ctx->bam_status_fseq )==FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;

  /* Hold ownership until pack acknowledges retirement of pending work. */
  if( FD_UNLIKELY( prev_bam_active && !bam_active && !ctx->ownership_gen_retired ) )
    fd_bam_tile_begin_ownership_generation( ctx, 0 );

  _Bool generation_ready = !ctx->bam_gen_fseq ||
                           fd_fseq_query( ctx->bam_gen_fseq )==((ulong)ctx->ownership_gen<<1);
  if( FD_UNLIKELY( ctx->ownership_gen_retired && !generation_ready ) ) {
    /* In the efficient layout an idle pack is parked and reads bam_gen
       only when woken.  Ring it on every refresh until it acknowledges,
       as a ring that races its park is lost. */
    if( stem && stem->sleep ) fd_sleep_ring( stem->sleep, ctx->pack_tile_id );
    return;
  }

  if( FD_UNLIKELY( !bam_active ) ) {
    ctx->bam_gossip_handoff_pending = 0U;
    if( FD_UNLIKELY( prev_bam_active ) ) fd_fseq_update( ctx->bam_status_fseq, 0UL );
  }

  /* Update a contact that is pending or not yet applied.  UNKNOWN
     (nothing applied yet) counts as the default contact. */
  fd_bam_contact_update_state_t applied = use_bam_contact ? FD_BAM_CONTACT_UPDATE_STATE_APPLIED_BAM
                                                          : FD_BAM_CONTACT_UPDATE_STATE_APPLIED_DEFAULT;
  _Bool suppress_activation_edge_update =
      use_bam_contact && !prev_bam_active && ctx->bam_gossip_handoff_pending;
  _Bool update_needed =
      ( !suppress_activation_edge_update && prev_bam_active != bam_active ) ||
      ( ctx->tpu_update_state      !=applied && ( use_bam_contact || ctx->tpu_update_state      !=FD_BAM_CONTACT_UPDATE_STATE_UNKNOWN ) ) ||
      ( ctx->client_id_update_state!=applied && ( use_bam_contact || ctx->client_id_update_state!=FD_BAM_CONTACT_UPDATE_STATE_UNKNOWN ) );
  if( FD_UNLIKELY( update_needed ) ) (void)fd_bam_gossip_update( ctx, stem, use_bam_contact );

  int shred_synced = fd_bam_shred_update( ctx, stem, bam_active );

  if( FD_LIKELY( bam_active && ctx->bam_status_fseq ) ) {
    if( FD_UNLIKELY( !shred_synced ) ) return;
    _Bool contact_applied = !use_bam_contact ||
                            !!( ctx->tpu_update_state       == FD_BAM_CONTACT_UPDATE_STATE_APPLIED_BAM &&
                                ctx->client_id_update_state == FD_BAM_CONTACT_UPDATE_STATE_APPLIED_BAM );
    _Bool waiting_for_gossip = !!( use_bam_contact &&
                                   ctx->bam_gossip_handoff_pending &&
                                   !fd_seq_ge( fd_fseq_query( ctx->bam_gossip_signed_fseq ), ctx->bam_gossip_handoff_target ) );
    if( FD_UNLIKELY( !contact_applied || waiting_for_gossip ) ) return;
    ctx->bam_gossip_handoff_pending = 0U;
    if( FD_UNLIKELY( !prev_bam_active ) ) fd_fseq_update( ctx->bam_status_fseq, FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE );
    ctx->ownership_gen_retired = 0U;
  }

  /* Only this tile sets or clears the override: wake its parked readers. */
  if( FD_UNLIKELY( stem && stem->sleep && prev_bam_active!=( bam_active && !!ctx->bam_status_fseq ) ) ) {
    fd_sleep_ring( stem->sleep, ctx->pack_tile_id );
    if( ctx->bundle_tile_id!=ULONG_MAX ) fd_sleep_ring( stem->sleep, ctx->bundle_tile_id );
  }
}

static void fd_bam_tile_handle_ctrl( fd_bam_tile_t * ctx );

static inline void
fd_bam_tile_begin_scheduler_generation( fd_bam_tile_t * ctx ) {
  ctx->scheduler_gen++;
  if( FD_UNLIKELY( !ctx->scheduler_gen ) ) ctx->scheduler_gen++;
  fd_bam_tile_begin_ownership_generation( ctx, 1 );
}

/* Two-phase fragment staging kind: bam_during_frag validates size and
   chunk range and copies the payload (every input is unreliable, so
   bam_after_frag never reads the dcache); bam_after_frag consumes the
   copy by kind.  NONE is the fail-closed state for unknown sizes, bad
   chunks, or unexpected in_idx; after_frag must no-op. */
enum {
  FD_BAM_FRAG_STAGED_NONE                  = 0U,
  FD_BAM_FRAG_STAGED_RESULT                = 1U, /* fd_bam_bundle_result_t from motor_bam or pack_bam_res */
  FD_BAM_FRAG_STAGED_LEADER                = 2U, /* fd_bam_leader_state_t from pack_bam_ldr */
  FD_BAM_FRAG_STAGED_REPLAY_BECAME_LEADER  = 3U, /* fd_became_leader_t: the leader slot and the parent it resets to */
  FD_BAM_FRAG_STAGED_REPLAY_SLOT_COMPLETED = 4U, /* fd_replay_slot_completed_t: epoch bound and slot-based schedule recheck */
  FD_BAM_FRAG_STAGED_REPLAY_NEXT_LEADER    = 5U  /* fd_replay_next_leader_t: schedule announcement, including no upcoming leader */
};

static inline void
fd_bam_note_replay_schedule_slot( fd_bam_tile_t * ctx,
                                  ulong           slot,
                                  ulong           slot_in_epoch,
                                  ulong           slots_per_epoch ) {
  ulong const old_recheck_slot = ctx->leader_schedule_recheck_slot;
  ulong       new_recheck_slot = old_recheck_slot;

  if( FD_LIKELY( slot!=ULONG_MAX ) ) ctx->registry.replay_slot = fd_ulong_max( ctx->registry.replay_slot, slot );

  if( FD_LIKELY( fd_bam_tile_leader_slot_known( ctx ) ) ) {
    new_recheck_slot = FD_BAM_LEADER_SCHEDULE_RECHECK_NONE_SLOT;
  } else if( FD_UNLIKELY( slot==ULONG_MAX ||
                          old_recheck_slot==FD_BAM_LEADER_SCHEDULE_RECHECK_DUE_SLOT ) ) {
    return;
  } else if( FD_UNLIKELY( old_recheck_slot!=FD_BAM_LEADER_SCHEDULE_RECHECK_NONE_SLOT &&
                          slot>=old_recheck_slot ) ) {
    new_recheck_slot = FD_BAM_LEADER_SCHEDULE_RECHECK_DUE_SLOT;
  } else {
    ulong recheck_slot = fd_ulong_sat_add( slot, FD_BAM_LEADER_SCHEDULE_RECHECK_SLOT_DELTA );
    if( FD_LIKELY( slot_in_epoch<slots_per_epoch ) ) {
      ulong epoch_recheck_slot = fd_ulong_sat_add( slot, slots_per_epoch - slot_in_epoch - 1UL );
      recheck_slot = fd_ulong_min( recheck_slot, epoch_recheck_slot );
    }
    if( ctx->next_leader_slot>slot ) recheck_slot = fd_ulong_min( recheck_slot, fd_ulong_sat_sub( ctx->next_leader_slot, FD_BAM_LEADER_SCHEDULE_NEAR_SLOT_CNT ) );

    /* RECHECK_NONE_SLOT is ULONG_MAX, so the min also covers it. */
    new_recheck_slot = recheck_slot<=slot ? FD_BAM_LEADER_SCHEDULE_RECHECK_DUE_SLOT : fd_ulong_min( old_recheck_slot, recheck_slot );
  }

  if( FD_UNLIKELY( new_recheck_slot!=old_recheck_slot ) ) {
    ctx->leader_schedule_recheck_slot = new_recheck_slot;
    ctx->leader_schedule_gate_start_ns = 0L;
  }
}

void
fd_bam_tile_housekeeping( fd_bam_tile_t * ctx ) {
  fd_bam_tile_handle_ctrl( ctx );
  long now_ns = fd_log_wallclock();
  ulong leader_slot = ctx->bam_leader_state.slot;
  if( FD_LIKELY( leader_slot!=ULONG_MAX ) ) {
    for( ulong i=0UL; i<FD_BAM_SLOT_INGRESS_TIMING_CNT; i++ ) {
      fd_bam_slot_ingress_timing_t * entry = &ctx->slot_ingress_timing[ i ];
      if( FD_LIKELY( !entry->valid ) ) continue;
      if( FD_LIKELY( leader_slot<=entry->slot ) ) continue;
      fd_bam_try_emit_slot_ingress_timing_summary( ctx, entry, leader_slot );
      if( FD_LIKELY( leader_slot-entry->slot<FD_BAM_SLOT_INGRESS_RETENTION_SLOTS ) ) continue;
      fd_bam_finalize_slot_ingress_rollup( ctx, entry, leader_slot );
    }
  }

  long log_interval_ns = FD_BAM_DISCONNECTED_WARN_INTERVAL_NS;
  long log_next_ns     = ctx->last_bam_status_log_nanos + log_interval_ns;
  fd_plugin_bam_update_status_t status = fd_bam_client_status( ctx );
  /* Wait for the client step to log the change, so the interval runs
     from the logged disconnect, not from the last connect. */
  if( FD_UNLIKELY( !fd_bam_tile_waiting_for_leader_slot( ctx ) && status==ctx->bam_status_logged && (
    status == FD_PLUGIN_MSG_BAM_UPDATE_STATUS_DISCONNECTED ||
    status == FD_PLUGIN_MSG_BAM_UPDATE_STATUS_CONNECTING ) && now_ns > log_next_ns ) ) {
    FD_LOG_WARNING(( "No BAM node connection in the last %ld seconds", log_interval_ns/(long)1e9 ) );
    ctx->last_bam_status_log_nanos = now_ns;
  }

  for( ulong i=0UL; i<FD_BAM_LEADER_SLOT_END_TRACKER_CNT; i++ ) {
    fd_bam_leader_slot_end_tracker_t * tracker = &ctx->leader_slot_end[ i ];
    if( FD_LIKELY( !tracker->valid || tracker->counted || !tracker->slot_end_ns || now_ns<tracker->slot_end_ns ) ) continue;

    if( FD_LIKELY( tracker->healthy_at_end ) ) {
      ulong result_idx = tracker->fresh_seen_before_end
        ? FD_METRICS_ENUM_BAM_HEALTHY_LEADER_SLOT_RESULT_V_FRESH_WORK_IDX
        : FD_METRICS_ENUM_BAM_HEALTHY_LEADER_SLOT_RESULT_V_NONE_IDX;
      ctx->metrics.healthy_leader_slot_result_cnt[ result_idx ]++;
    }
    tracker->counted = 1U;
  }

  _Bool bam_active = status==FD_PLUGIN_MSG_BAM_UPDATE_STATUS_CONNECTED_HEALTHY;
  if( FD_LIKELY( bam_active ) ) ctx->bam_admitted_epoch_end = ctx->epoch_slot0+ctx->epoch_slot_cnt;
  fd_bam_publish_active_state( ctx, ctx->stem, bam_active );
  ctx->bam_status_recent = status;

  if( FD_UNLIKELY( fd_keyswitch_state_query( ctx->keyswitch )==FD_KEYSWITCH_STATE_SWITCH_PENDING ) ) {
    ctx->halt_signing = 1U;
    fd_bam_tile_begin_scheduler_generation( ctx );
    fd_bam_client_reset( ctx );
    fd_memcpy( ctx->bam_identity_pubkey, ctx->keyswitch->bytes, 32UL );
    fd_base58_encode_32( ctx->keyswitch->bytes, NULL, ctx->bam_identity_pubkey_b58 );
    ctx->next_leader_slot                 = ULONG_MAX;
    ctx->bam_admitted_epoch_end           = 0UL;
    ctx->leader_schedule_gate_start_ns    = 0L;
    ctx->leader_schedule_recheck_slot     = FD_BAM_LEADER_SCHEDULE_RECHECK_DUE_SLOT;
    ctx->bam_stream_reject_hash           = 0UL;
    ctx->bam_leader_state                 = (fd_bam_leader_state_t){ .slot = ULONG_MAX };
    ctx->bam_leader_pending               = 0U;
    fd_keyswitch_state( ctx->keyswitch, FD_KEYSWITCH_STATE_COMPLETED );
    FD_LOG_NOTICE(( "BAM identity pubkey updated to %s", ctx->bam_identity_pubkey_b58 ));
  }

  if( FD_UNLIKELY( fd_keyswitch_state_query( ctx->keyswitch )==FD_KEYSWITCH_STATE_UNHALT_PENDING ) ) {
    ctx->backoff_until = 0L;
    ctx->halt_signing  = 0U;
    ctx->next_step_deadline = 0L;
    fd_keyswitch_state( ctx->keyswitch, FD_KEYSWITCH_STATE_COMPLETED );
  }
}

static void
bam_during_frag( fd_bam_tile_t * ctx,
                 ulong           in_idx,
                 ulong           seq,
                 ulong           sig,
                 ulong           chunk,
                 ulong           sz,
                 ulong           ctl ) {
  (void)seq;
  (void)ctl;

  ctx->frag_staged_kind = FD_BAM_FRAG_STAGED_NONE;

  fd_bam_in_ctx_t const * frag_in     = NULL;
  ulong                   expected_sz = sizeof(fd_bam_bundle_result_t);
  uchar                   staged_kind = FD_BAM_FRAG_STAGED_RESULT;
  char const *            frag_what   = "BAM result fragment";

  if( FD_UNLIKELY( in_idx == ctx->replay_in_idx ) ) {
    frag_in     = &ctx->replay_in;
    if( sig==REPLAY_SIG_BECAME_LEADER ) {
      expected_sz = sizeof(fd_became_leader_t);
      staged_kind = FD_BAM_FRAG_STAGED_REPLAY_BECAME_LEADER;
      frag_what   = "replay became-leader fragment";
    } else if( sig==REPLAY_SIG_NEXT_LEADER ) {
      expected_sz = sizeof(fd_replay_next_leader_t);
      staged_kind = FD_BAM_FRAG_STAGED_REPLAY_NEXT_LEADER;
      frag_what   = "replay next-leader fragment";
    } else if( FD_LIKELY( sig==REPLAY_SIG_SLOT_COMPLETED ) ) {
      expected_sz = sizeof(fd_replay_slot_completed_t);
      staged_kind = FD_BAM_FRAG_STAGED_REPLAY_SLOT_COMPLETED;
      frag_what   = "replay slot-completed fragment";
    } else {
      return;
    }
  } else if( FD_LIKELY( in_idx == ctx->motor_bam_in_idx ) ) {
    frag_in   = &ctx->motor_result_in;
    frag_what = "motor->bam result fragment";
  } else if( FD_LIKELY( in_idx == ctx->pack_bam_leader_in_idx ) ) {
    frag_in     = &ctx->pack_leader_in;
    expected_sz = sizeof(fd_bam_leader_state_t);
    staged_kind = FD_BAM_FRAG_STAGED_LEADER;
    frag_what   = "pack->bam leader fragment";
  } else if( FD_LIKELY( in_idx == ctx->pack_bam_result_in_idx ) ) {
    frag_in   = &ctx->pack_result_in;
    frag_what = "pack->bam result fragment";
  } else {
    return;
  }

  if( FD_UNLIKELY( sz != expected_sz ) ) {
    FD_LOG_WARNING(( "Unexpected %s size %lu", frag_what, sz ));
    return;
  }
  if( FD_UNLIKELY( chunk < frag_in->chunk0 || chunk > frag_in->wmark ) ) {
    FD_LOG_WARNING(( "%s chunk %lu out of range [%lu,%lu]", frag_what, chunk, frag_in->chunk0, frag_in->wmark ));
    return;
  }
  /* All inputs are unreliable: copy before the stem's overrun check. */
  void const * payload = fd_chunk_to_laddr_const( frag_in->mem, chunk );
  switch( staged_kind ) {
  case FD_BAM_FRAG_STAGED_RESULT:
    ctx->frag_staged.result = *(fd_bam_bundle_result_t const *)payload;
    break;
  case FD_BAM_FRAG_STAGED_LEADER:
    ctx->frag_staged.leader = *(fd_bam_leader_state_t const *)payload;
    break;
  case FD_BAM_FRAG_STAGED_REPLAY_BECAME_LEADER: {
    /* Becoming leader resets to the parent of the leader slot. */
    fd_became_leader_t const * became_leader = payload;
    ctx->frag_staged.reset.next_leader_slot = became_leader->slot;
    ctx->frag_staged.reset.completed_slot   = became_leader->parent_slot;
    break;
  }
  case FD_BAM_FRAG_STAGED_REPLAY_NEXT_LEADER: {
    fd_replay_next_leader_t const * next_leader = payload;
    ctx->frag_staged.reset.next_leader_slot = next_leader->next_leader_slot;
    ctx->frag_staged.reset.completed_slot   = next_leader->slot;
    break;
  }
  case FD_BAM_FRAG_STAGED_REPLAY_SLOT_COMPLETED: {
    fd_replay_slot_completed_t const * slot_completed = payload;
    ctx->frag_staged.slot_completed.slot            = slot_completed->slot;
    ctx->frag_staged.slot_completed.slot_in_epoch   = slot_completed->slot_in_epoch;
    ctx->frag_staged.slot_completed.slots_per_epoch = slot_completed->slots_per_epoch;
    break;
  }
  }
  ctx->frag_staged_kind = staged_kind;
}

static void
bam_after_frag( fd_bam_tile_t *     ctx,
                ulong               in_idx FD_PARAM_UNUSED,
                ulong               seq    FD_PARAM_UNUSED,
                ulong               sig    FD_PARAM_UNUSED,
                ulong               sz     FD_PARAM_UNUSED,
                ulong               tsorig FD_PARAM_UNUSED,
                ulong               tspub  FD_PARAM_UNUSED,
                fd_stem_context_t * stem   FD_PARAM_UNUSED ) {
  uchar const staged_kind = ctx->frag_staged_kind;
  switch( staged_kind ) {
  case FD_BAM_FRAG_STAGED_RESULT: {
    fd_bam_enqueue_result( ctx, &ctx->frag_staged.result );
    break;
  }
  case FD_BAM_FRAG_STAGED_LEADER: {
    fd_bam_leader_state_t const * leader_state = &ctx->frag_staged.leader;
    ulong const prev_slot = ctx->bam_leader_state.slot;
    fd_bam_stage_leader_state( ctx, leader_state );
    if( FD_UNLIKELY( prev_slot!=leader_state->slot &&
                     ctx->bam_stream &&
                     ctx->bam_stream_live &&
                     fd_bam_send_leader_state( ctx, &ctx->bam_leader_state ) ) ) {
      ctx->bam_leader_pending = 0U;
    }
    break;
  }
  case FD_BAM_FRAG_STAGED_REPLAY_BECAME_LEADER:
  case FD_BAM_FRAG_STAGED_REPLAY_NEXT_LEADER: {
    struct fd_bam_staged_reset const * reset = &ctx->frag_staged.reset;
    /* NEXT_LEADER can explicitly clear the leader slot. */
    ctx->next_leader_slot = reset->next_leader_slot;
    if( FD_LIKELY( fd_bam_tile_leader_slot_known( ctx ) ) ) ctx->leader_schedule_gate_start_ns = 0L;
    fd_bam_note_replay_schedule_slot( ctx, reset->completed_slot, ULONG_MAX, 0UL );
    break;
  }
  case FD_BAM_FRAG_STAGED_REPLAY_SLOT_COMPLETED: {
    struct fd_bam_staged_slot_completed const * slot_completed = &ctx->frag_staged.slot_completed;
    /* A fork still in the previous epoch does not move the epoch back. */
    ulong epoch_slot0 = slot_completed->slot - slot_completed->slot_in_epoch;
    if( FD_LIKELY( slot_completed->slot_in_epoch<=slot_completed->slot &&
                   slot_completed->slot_in_epoch<slot_completed->slots_per_epoch &&
                   epoch_slot0>=ctx->epoch_slot0 ) ) {
      /* A new epoch ends a rejection streak: a validator still rejected
         warns once per epoch. */
      if( FD_UNLIKELY( ctx->epoch_slot_cnt && epoch_slot0!=ctx->epoch_slot0 ) ) ctx->bam_stream_reject_hash = 0UL;
      ctx->epoch_slot0    = epoch_slot0;
      ctx->epoch_slot_cnt = slot_completed->slots_per_epoch;
    }
    fd_bam_note_replay_schedule_slot( ctx, slot_completed->slot, slot_completed->slot_in_epoch, slot_completed->slots_per_epoch );
    break;
  }
  case FD_BAM_FRAG_STAGED_NONE:
    break;
  }
  if( FD_UNLIKELY( staged_kind!=FD_BAM_FRAG_STAGED_NONE ) )
    ctx->next_step_deadline = 0L;
  ctx->frag_staged_kind = FD_BAM_FRAG_STAGED_NONE;
}

void
fd_bam_test_receive_ingress_frag( fd_bam_tile_t * ctx,
                                  ulong           in_idx,
                                  ulong           sig,
                                  ulong           chunk,
                                  ulong           sz ) {
  bam_during_frag( ctx, in_idx, 0UL, sig, chunk, sz, 0UL );
  bam_after_frag( ctx, in_idx, 0UL, sig, sz, 0UL, 0UL, NULL );
}

/* As fd_bam_test_receive_ingress_frag, but the producer overwrites the
   payload (sz bytes at payload) between during_frag and after_frag, as a
   lapping producer on an unreliable link can before the overrun check. */
void
fd_bam_test_receive_ingress_frag_lapped( fd_bam_tile_t * ctx,
                                         ulong           in_idx,
                                         ulong           sig,
                                         ulong           chunk,
                                         ulong           sz,
                                         void *          payload ) {
  bam_during_frag( ctx, in_idx, 0UL, sig, chunk, sz, 0UL );
  fd_memset( payload, 0xA5, sz );
  bam_after_frag( ctx, in_idx, 0UL, sig, sz, 0UL, 0UL, NULL );
}

void
fd_bam_test_metrics_write( fd_bam_tile_t * ctx ) {
  metrics_write( ctx );
}

static inline _Bool
fd_bam_tile_override_active( fd_bam_tile_t const * ctx ) {
  return fd_fseq_query( ctx->bam_status_fseq ) & FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
}

#define STEM_LAZY ((long)10e6)

/* Housekeeping drives an ownership handoff, which is pending while the
   override lags the client's health (pack's acknowledgement then the
   release, or an activation awaiting gossip).  A parked tile runs
   housekeeping only when woken, so meanwhile wake at its cadence. */

static long
next_deadline( fd_bam_tile_t * ctx ) {
  long deadline = ( ctx->halt_signing || ctx->waker_paused ) ? LONG_MAX : ctx->next_step_deadline;
  if( FD_UNLIKELY( ( fd_bam_client_status( ctx )==FD_PLUGIN_MSG_BAM_UPDATE_STATUS_CONNECTED_HEALTHY )!=fd_bam_tile_override_active( ctx ) ) )
    deadline = fd_long_min( deadline, fd_bam_now()+STEM_LAZY );
  return deadline==LONG_MAX ? LONG_MAX : fd_clock_tile_wallclock_to_tickcount( ctx->clock, deadline );
}

static void
before_credit( fd_bam_tile_t *    ctx,
               fd_stem_context_t * stem,
               int *               charge_busy ) {
  if( FD_UNLIKELY( fd_clock_tile_recal_due( ctx->clock ) ) ) fd_clock_tile_recal( ctx->clock );
  if( FD_UNLIKELY( !ctx->stem ) ) ctx->stem = stem;
  if( FD_UNLIKELY( ctx->halt_signing ) ) {
    if( FD_UNLIKELY( ctx->waker_fseq && fd_fseq_query( ctx->waker_fseq )==1UL ) ) {
      fd_fseq_update( ctx->waker_fseq, 0UL );
      fd_waker_client_rearm( ctx->waker_client_idx );
    }
    return;
  }
  /* Preserve receive backpressure during a healthy activation handoff, but
     keep stepping an inactive client that needs transport recovery. */
  int can_step = bam_pending_txn_empty( ctx->pending_txns ) ||
                 ( !fd_bam_tile_override_active( ctx ) &&
                   ( ctx->defer_reset ||
                     fd_bam_client_status( ctx )!=FD_PLUGIN_MSG_BAM_UPDATE_STATUS_CONNECTED_HEALTHY ) );
  int fired = ctx->waker_fseq && fd_fseq_query( ctx->waker_fseq )==1UL;
  if( FD_UNLIKELY( !can_step ) ) {
    /* Keep scheduler receive backpressure without pinning the stem awake
       on a socket that remains readable while the verify queue is full. */
    if( FD_UNLIKELY( fired ) ) {
      fd_fseq_update( ctx->waker_fseq, 0UL );
      ctx->waker_paused = 1U; /* outer epoll is one-shot; rearm after drain */
    } else if( FD_UNLIKELY( !ctx->waker_paused ) ) {
      ctx->waker_paused = 2U; /* still armed; a stale step deadline must not veto a backpressure park */
    }
    return;
  }
  /* A pause consumed a fire without rearming: resume as that fire. */
  fired |= ctx->waker_paused==1U;
  ctx->waker_paused = 0U;
  long now = fd_bam_now();
  if( FD_UNLIKELY( fired || now>=ctx->next_step_deadline ) ) {
    if( FD_LIKELY( fired ) ) fd_fseq_update( ctx->waker_fseq, 0UL );
    int busy = 0;
    fd_bam_client_step( ctx, &busy );
    long step_end = fd_bam_now();
    int reg_busy = 0;
    long reg_deadline = LONG_MAX;
    fd_bam_registry_step( ctx, &reg_busy, &reg_deadline ); /* its sockets share the waker set */
    if( FD_LIKELY( fired ) ) fd_waker_client_rearm( ctx->waker_client_idx );
    busy |= reg_busy;
    *charge_busy |= busy;
    ctx->next_step_deadline = busy ? 0L : fd_long_min( fd_bam_client_next_deadline( ctx, step_end ), reg_deadline );
    /* Without a waker (performance layout) nothing reports socket
       readiness, so poll an open socket again shortly after an idle step. */
    if( FD_LIKELY( !ctx->waker_fseq && ctx->tcp_sock>=0 ) )
      ctx->next_step_deadline = fd_long_min( ctx->next_step_deadline, step_end+FD_BAM_GRPC_RX_POLL_INTERVAL_NS );
  }
}

static void
after_credit( fd_bam_tile_t *  ctx,
              fd_stem_context_t * stem,
              int *               opt_poll_in FD_PARAM_UNUSED,
              int *               charge_busy ) {
  if( FD_UNLIKELY( !ctx->stem ) ) ctx->stem = stem;

  ulong drain_cnt = 0UL;
  _Bool drain_enabled = fd_bam_tile_override_active( ctx );
  while( FD_LIKELY( drain_enabled ) &&
         FD_LIKELY( !bam_pending_txn_empty( ctx->pending_txns ) ) &&
         FD_LIKELY( drain_cnt<STEM_BURST ) ) {
    fd_bam_pending_txn_t const * head = bam_pending_txn_peek_head_const( ctx->pending_txns );
    ulong batch_cnt = (ulong)head->batch_cnt;

    if( FD_UNLIKELY( drain_cnt + batch_cnt > STEM_BURST ) ) break;
    /* This can run while bam_verif is short (see check_credit), so
       forward a batch only when all of it fits in bam_verif's credits. */
    if( FD_UNLIKELY( stem->cr_avail[ ctx->verify_out.idx ]<batch_cnt ) ) break;

    for( ulong i=0UL; i<batch_cnt; i++ ) {
      fd_bam_pending_txn_t const * pending = bam_pending_txn_peek_head_const( ctx->pending_txns );
      fd_txn_m_t * txnm = fd_chunk_to_laddr( ctx->verify_out.mem, ctx->verify_out.chunk );
      *txnm = (fd_txn_m_t) {
        .payload_sz             = pending->payload_sz,
        .txn_t_sz               = pending->txn_t_sz,
        .source_tpu             = FD_TXN_M_TPU_SOURCE_BAM,
        .first_seen_nanos       = pending->first_seen_nanos,
        .bam = {
          /* Pack reuses block-engine bundle metadata for atomic BAM assembly.
             bundle_id 0 means "not a bundle", so seq_id is shifted by one. */
          .bundle_id         = pending->revert_on_error ? ((ulong)pending->seq_id) + 1UL : 0UL,
          .bundle_txn_cnt    = (pending->revert_on_error && !pending->batch_idx) ? (ulong)pending->batch_cnt : 0UL,
          .max_schedule_slot = pending->max_schedule_slot,
          .seq_id            = pending->seq_id,
          .scheduler_gen     = ctx->scheduler_gen,
          .ownership_gen     = ctx->ownership_gen,
          .txn_cnt           = pending->batch_cnt,
          .batch_idx         = pending->batch_idx,
          .revert_on_error   = !!pending->revert_on_error,
        },
      };
      fd_memcpy( fd_txn_m_payload( txnm ), pending->payload, pending->payload_sz );
      fd_memcpy( fd_txn_m_txn_t( txnm ), pending->txn_t, pending->txn_t_sz );

      ulong sz = fd_txn_m_realized_footprint( txnm, !!pending->txn_t_sz, 0 );
      fd_bam_out_publish( stem, &ctx->verify_out, pending->revert_on_error ? 1UL : 0UL, sz );
      if( FD_LIKELY( i+1UL==batch_cnt ) ) {
        ctx->metrics.ingress_batch_published_cnt++;
        if( FD_UNLIKELY( pending->revert_on_error ) ) ctx->metrics.atomic_batch_published_cnt++;
      }
      bam_pending_txn_remove_head( ctx->pending_txns );
      drain_cnt++;
      ctx->metrics.transaction_published_cnt++;
    }
  }

  /* Leave opt_poll_in set so the stem polls a feedback frag between
     drain passes.  A batch is never split across a poll. */
  if( FD_UNLIKELY( drain_cnt ) ) *charge_busy = 1;
}

void
fd_bam_test_before_credit( fd_bam_tile_t *    ctx,
                           fd_stem_context_t * stem,
                           int *               charge_busy ) {
  before_credit( ctx, stem, charge_busy );
}

void
fd_bam_test_after_credit( fd_bam_tile_t *    ctx,
                          fd_stem_context_t * stem,
                          int *               opt_poll_in,
                          int *               charge_busy ) {
  after_credit( ctx, stem, opt_poll_in, charge_busy );
}

long
fd_bam_test_next_deadline( fd_bam_tile_t * ctx ) {
  return next_deadline( ctx );
}

/* check_credit runs every run loop iteration and only acts when the
   stem's default check (every reliable out has STEM_BURST credits)
   reports backpressure.  after_credit checks bam_verif credits per
   batch, so a short bam_verif must not stop the stem from polling the
   feedback links (motor_bam, pack_bam_res; unreliable, so a
   stalled BAM tile never backpressures their producers) that the
   verify pipeline transitively waits on.  The loop is released when
   nothing is queued, the head batch fits in bam_verif's credits, or a
   polled in has a frag waiting.  Otherwise it stays backpressured, so
   an efficient-mode park is still woken by verify returning credits.
   Feedback frags do not wake such a park; they are drained when
   credits return or the park deadline expires.  While before_credit
   holds the client for the queued batches, feedback results could not
   go out sooner anyway.  Every other reliable out keeps the STEM_BURST
   reservation. */

static inline __attribute__((always_inline)) void
check_credit( fd_bam_tile_t *     ctx,
              fd_stem_context_t * stem,
              int *               charge_busy FD_PARAM_UNUSED,
              int *               is_backpressured ) {
  if( FD_LIKELY( !*is_backpressured ) ) return;
  for( ulong out_idx=0UL; out_idx<ctx->out_cnt; out_idx++ ) {
    if( FD_UNLIKELY( out_idx!=ctx->verify_out.idx &&
                     stem->out_reliable[ out_idx ] &&
                     stem->cr_avail[ out_idx ]<STEM_BURST ) ) return;
  }
  if( FD_UNLIKELY( bam_pending_txn_empty( ctx->pending_txns ) ||
                   stem->cr_avail[ ctx->verify_out.idx ]>=(ulong)bam_pending_txn_peek_head_const( ctx->pending_txns )->batch_cnt ) ) {
    *is_backpressured = 0;
    return;
  }
  /* Same pending frag test as the stem's park */
  for( ulong i=0UL; i<ctx->polled_in_cnt; i++ ) {
    if( FD_UNLIKELY( fd_seq_diff( stem->in[ i ].seq, fd_frag_meta_seq_query( stem->in[ i ].mline ) )<=0L ) ) {
      *is_backpressured = 0;
      return;
    }
  }
}

void
fd_bam_test_check_credit( fd_bam_tile_t *     ctx,
                          fd_stem_context_t * stem,
                          int *               charge_busy,
                          int *               is_backpressured ) {
  check_credit( ctx, stem, charge_busy, is_backpressured );
}

/* fd_bam_tile_ctrl_update_current publishes the running config to
   ctrl (always set when called), an unset URL/SNI meaning no endpoint. */

static void
fd_bam_tile_ctrl_update_current( fd_bam_tile_t * ctx ) {
  ctx->ctrl->url[0]  = '\0';
  ctx->ctrl->sni[0]  = '\0';
  ctx->ctrl->node[0] = '\0';
  ctx->ctrl->enable = ctx->enabled;
  FD_VOLATILE( ctx->ctrl->applied_enable ) = ctx->enabled;
  /* Registry mode reports the registry URL and the node it picked; the
     node's IP is its TLS name, so there is no SNI. */
  if( ctx->registry.on ) {
    fd_bam_registry_t const * reg = &ctx->registry;
    fd_cstr_ncpy( ctx->ctrl->url, reg->url, sizeof(ctx->ctrl->url) );
    if( reg->have_dial ) fd_cstr_printf( ctx->ctrl->node, sizeof(ctx->ctrl->node), NULL, FD_IP4_ADDR_FMT ":%hu",
                                         FD_IP4_ADDR_FMT_ARGS( reg->dial_ip4 ), reg->dial_port );
    else                 fd_cstr_ncpy( ctx->ctrl->node, "(none)", sizeof(ctx->ctrl->node) );
    return;
  }
  if( FD_UNLIKELY( !ctx->server_fqdn_len || !ctx->server_tcp_port ) ) return;
  snprintf( ctx->ctrl->url, sizeof(ctx->ctrl->url), "%s://%.*s:%u",
            ctx->is_ssl ? "https" : "http", ctx->server_fqdn_len, ctx->server_fqdn, ctx->server_tcp_port );
  fd_cstr_ncpy( ctx->ctrl->sni, ctx->server_sni, sizeof( ctx->ctrl->sni ) );
}

static void
fd_bam_tile_clear_dial( fd_bam_tile_t * ctx ) {
  ctx->server_fqdn[0]  = '\0';
  ctx->server_fqdn_len = 0U;
  ctx->server_sni[0]   = '\0';
  ctx->server_sni_len  = 0U;
  ctx->server_tcp_port = 0U;
  ctx->is_ssl          = 0U;
}

int
fd_bam_tile_dial_node( fd_bam_tile_t *                ctx,
                       fd_bam_registry_node_t const * node ) {
  if( ctx->registry.have_dial && ctx->registry.dial_ip4==node->ip4 &&
      ctx->registry.dial_port==node->grpc_port && ctx->is_ssl &&
      ctx->server_tcp_port==node->grpc_port ) return 0;

  char host[ 16 ];
  ulong host_len = 0UL;
  fd_cstr_printf( host, sizeof(host), &host_len, FD_IP4_ADDR_FMT, FD_IP4_ADDR_FMT_ARGS( node->ip4 ) );
  fd_cstr_ncpy( ctx->server_fqdn, host, sizeof(ctx->server_fqdn) );
  ctx->server_fqdn_len = (ushort)host_len;
  fd_cstr_ncpy( ctx->server_sni, host, sizeof(ctx->server_sni) );
  ctx->server_sni_len = (ushort)host_len;
  ctx->server_tcp_port = node->grpc_port;
  ctx->is_ssl = 1;
  ctx->registry.have_dial = 1;
  ctx->registry.dial_ip4  = node->ip4;
  ctx->registry.dial_port = node->grpc_port;
  ctx->registry.select_cnt++;
  if( ctx->grpc_client ) {
    fd_grpc_client_set_authority( ctx->grpc_client, host, host_len, node->grpc_port );
    fd_grpc_client_set_https( ctx->grpc_client, 1 );
  }
  fd_bam_tile_begin_scheduler_generation( ctx );
  fd_bam_client_reset( ctx );
  ctx->backoff_until = 0L;
  ctx->next_step_deadline = 0L;
  /* Only node: set-bam may be filling the request fields right now. */
  if( ctx->ctrl ) fd_cstr_printf( ctx->ctrl->node, sizeof(ctx->ctrl->node), NULL, "%s:%hu", host, node->grpc_port );
  return 1;
}

static void
fd_bam_tile_clear_endpoint( fd_bam_tile_t * ctx ) {
  fd_bam_tile_clear_dial( ctx );
  ctx->enabled = 0U;
}

/* fd_bam_tile_check_tls checks a direct URL before it is used.  It
   fails if the URL is https and verified but the system CA bundle was
   not found, and warns if it is https and unverified. */
static int
fd_bam_tile_check_tls( fd_bam_tile_t * ctx,
                       int             is_ssl,
                       char *          err,
                       ulong           err_sz ) {
  if( !is_ssl ) return 0;
  if( FD_UNLIKELY( !ctx->registry.cert_verify_cfg ) ) {
    FD_LOG_WARNING(( "[tiles.bam.tls_cert_verify] is disabled.  The BAM node certificate "
                     "will not be verified.  This is insecure." ));
    return 0;
  }
  if( FD_UNLIKELY( !ctx->ca_store->cnt ) ) {
    fd_cstr_printf( err, err_sz, NULL, "BAM https URL needs the system CA certificate bundle, which was not found" );
    return -1;
  }
  return 0;
}

static char
fd_bam_tile_apply_ctrl_request( fd_bam_tile_t * ctx,
                                char *          err,
                                ulong           err_sz ) {
  uchar command = ctx->ctrl->command;
  if( FD_UNLIKELY( !command ) ) {
    fd_cstr_printf( err, err_sz, NULL, "No BAM update requested" );
    return -1;
  }

  ushort new_port = ctx->server_tcp_port;
  _Bool  new_ssl  = ctx->is_ssl;
  char   new_host[ FD_FQDN_BUF_MAX ] = {0};
  _Bool  need_reset = 0;
  _Bool  scheduler_work_stale = 0;
  int    registry_url = 0;

  if( command & FD_BAM_CTRL_CMD_URL ) {
    char const * p = ctx->ctrl->url;
    while( *p && fd_isspace( (int)*p ) ) p++;

    if( FD_UNLIKELY( !*p ) ) {
      /* Runtime blank URL means "clear BAM URL" and disable the client. */
      fd_bam_registry_disable( ctx );
      need_reset = !!ctx->server_fqdn_len || !!ctx->server_sni_len || !!ctx->server_tcp_port || !!ctx->is_ssl || !!ctx->enabled;
      scheduler_work_stale = 1;
      fd_bam_tile_clear_endpoint( ctx );
      fd_grpc_client_set_authority( ctx->grpc_client, ctx->server_sni, ctx->server_sni_len, ctx->server_tcp_port );
      fd_grpc_client_set_https( ctx->grpc_client, ctx->is_ssl );
      goto finalize;
    }

    fd_url_t runtime_url;
    if( FD_UNLIKELY( fd_url_parse_endpoint( &runtime_url, ctx->ctrl->url, strlen( ctx->ctrl->url ), &new_port, &new_ssl, "runtime BAM url" ) < 0 ) ) {
      fd_cstr_printf( err, err_sz, NULL, "Invalid BAM URL `%s`", ctx->ctrl->url );
      return -1;
    }
    if( FD_UNLIKELY( !runtime_url.host_len ) ) {
      fd_cstr_printf( err, err_sz, NULL, "BAM URL `%s` missing host", ctx->ctrl->url );
      return -1;
    }
    if( FD_UNLIKELY( !runtime_url.port_len ) ) new_port = new_ssl ? FD_BAM_HTTPS_PORT : FD_BAM_HTTP_PORT;

    if( FD_UNLIKELY( ( command & FD_BAM_CTRL_CMD_SNI ) && fd_bam_registry_is_url( &runtime_url ) ) ) {
      fd_cstr_printf( err, err_sz, NULL, "--sni does not apply to a BAM registry URL; nodes are verified by IP" );
      return -1;
    }
    int reg_rc = fd_bam_registry_take_url( ctx, ctx->ctrl->url, &runtime_url, new_ssl, new_port, err, err_sz );
    if( reg_rc<0 ) return -1;
    if( reg_rc>0 ) {
      registry_url = 1;
      if( !ctx->registry.have_dial ) {
        fd_bam_tile_clear_dial( ctx );
        if( ctx->grpc_client ) fd_grpc_client_set_authority( ctx->grpc_client, "", 0UL, 0 );
        need_reset = 1;
        scheduler_work_stale = 1;
      }
    } else {
      fd_memcpy( new_host, runtime_url.host, runtime_url.host_len );
      new_host[ runtime_url.host_len ] = '\0';
      scheduler_work_stale = !!( strcmp( new_host, ctx->server_fqdn ) ||
                                 new_port != ctx->server_tcp_port ||
                                 new_ssl != !!ctx->is_ssl );
    }
  } else {
    if( FD_UNLIKELY( ( command & FD_BAM_CTRL_CMD_SNI ) && ctx->registry.on ) ) {
      fd_cstr_printf( err, err_sz, NULL, "--sni does not apply to a BAM registry URL; nodes are verified by IP" );
      return -1;
    }
    fd_cstr_ncpy( new_host, ctx->server_fqdn, sizeof( new_host ) );
  }

  if( !registry_url ) {
    char new_sni[ FD_SNI_BUF_MAX ] = {0};
    if( command & FD_BAM_CTRL_CMD_SNI ) {
      fd_cstr_ncpy( new_sni, ctx->ctrl->sni, sizeof( new_sni ) );
      if( FD_UNLIKELY( !new_sni[0] ) ) fd_cstr_ncpy( new_sni, new_host, sizeof( new_sni ) );
    } else if( command & FD_BAM_CTRL_CMD_URL ) {
      fd_cstr_ncpy( new_sni, new_host, sizeof( new_sni ) );
    } else {
      fd_cstr_ncpy( new_sni, ctx->server_sni, sizeof( new_sni ) );
    }
    if( FD_UNLIKELY( fd_cstr_nlen( new_sni, sizeof(new_sni) )>=sizeof(ctx->tls->server_name) ) ) {
      fd_cstr_printf( err, err_sz, NULL, "BAM TLS server name exceeds %lu bytes", sizeof(ctx->tls->server_name)-1UL );
      return -1;
    }
    if( command & FD_BAM_CTRL_CMD_URL ) {
      if( FD_UNLIKELY( fd_bam_tile_check_tls( ctx, new_ssl, err, err_sz ) ) ) return -1;
      /* Leave registry mode only once the direct URL is known good. */
      if( ctx->registry.on ) fd_bam_registry_disable( ctx );
      fd_cstr_ncpy( ctx->server_fqdn, new_host, sizeof( ctx->server_fqdn ) );
      ctx->server_fqdn_len = (ushort)fd_cstr_nlen( ctx->server_fqdn, sizeof( ctx->server_fqdn ) );
      ctx->server_tcp_port = new_port;
      ctx->is_ssl          = new_ssl;
    }
    if( command & (FD_BAM_CTRL_CMD_URL | FD_BAM_CTRL_CMD_SNI) ) {
      scheduler_work_stale |= !!strcmp( new_sni, ctx->server_sni );
      fd_cstr_ncpy( ctx->server_sni, new_sni, sizeof( ctx->server_sni ) );
      ctx->server_sni_len = (ushort)fd_cstr_nlen( ctx->server_sni, sizeof( ctx->server_sni ) );
      fd_grpc_client_set_authority( ctx->grpc_client, ctx->server_sni, ctx->server_sni_len, ctx->server_tcp_port );
      fd_grpc_client_set_https( ctx->grpc_client, ctx->is_ssl );
      need_reset = 1;
    }
  }

  uchar new_enable = (uchar)( ( command & FD_BAM_CTRL_CMD_ENABLE ) ? !!ctx->ctrl->enable : ctx->enabled );
  if( ( command & FD_BAM_CTRL_CMD_ENABLE ) && ( new_enable != ctx->enabled ) ) {
    scheduler_work_stale |= !new_enable;
    ctx->enabled = new_enable;
    need_reset = 1;
  }

finalize:
  if( FD_UNLIKELY( scheduler_work_stale ) ) fd_bam_tile_begin_scheduler_generation( ctx );
  if( FD_LIKELY( need_reset ) ) {
    fd_bam_client_reset( ctx );
    ctx->backoff_until = 0; /* Clear any backoff so admin-triggered changes take effect immediately. */
    ctx->next_step_deadline = 0L;
    ctx->bam_stream_reject_hash = 0UL;
  }

  fd_bam_tile_ctrl_update_current( ctx );
  err[0] = '\0';
  return 0;
}

static void
fd_bam_tile_handle_ctrl( fd_bam_tile_t * ctx ) {
  /* Claim a new request. */
  if( FD_LIKELY( !ctx->ctrl ||
                 FD_VOLATILE_CONST( ctx->ctrl->state )!=FD_BAM_CTRL_STATE_REQUEST ||
                 FD_ATOMIC_CAS( &ctx->ctrl->state, FD_BAM_CTRL_STATE_REQUEST, FD_BAM_CTRL_STATE_APPLYING )!=FD_BAM_CTRL_STATE_REQUEST ) ) return;

  char err[ FD_BAM_CTRL_ERR_MAX ];
  err[0] = '\0';
  int rc = fd_bam_tile_apply_ctrl_request( ctx, err, sizeof(err) );
  /* Revert the request fields to the actual state so set-bam sees the correct values next time */
  if( FD_UNLIKELY( rc ) ) fd_bam_tile_ctrl_update_current( ctx );
  fd_cstr_ncpy( ctx->ctrl->error, err, sizeof( ctx->ctrl->error ) );
  FD_COMPILER_MFENCE();
  FD_VOLATILE( ctx->ctrl->state ) = rc ? FD_BAM_CTRL_STATE_ERROR : FD_BAM_CTRL_STATE_SUCCESS;
}

static void
fd_bam_tile_parse_endpoint( fd_bam_tile_t *        ctx,
                            fd_topo_tile_t const * tile ) {
  if( FD_UNLIKELY( !tile->bam.url[0] ) ) {
    fd_bam_tile_clear_endpoint( ctx );
    fd_bam_tile_ctrl_update_current( ctx );
    return;
  }

  fd_url_t url[1];
  _Bool is_ssl = 0;
  if( FD_UNLIKELY( fd_url_parse_endpoint( url, tile->bam.url, strlen( tile->bam.url ), &ctx->server_tcp_port, &is_ssl, "[tiles.bam.url]" )<0 ) )
    FD_LOG_CRIT(( "Failed to parse BAM endpoint" ));
  if( FD_UNLIKELY( url->host_len>=sizeof(ctx->server_fqdn) ||
                   url->host_len>=sizeof(ctx->server_sni) ||
                   url->host_len>=sizeof(ctx->tls->server_name) ) )
    FD_LOG_ERR(( "[tiles.bam.url] hostname exceeds BAM TLS name capacity" ));
  if( FD_UNLIKELY( !url->port_len ) ) ctx->server_tcp_port = is_ssl ? FD_BAM_HTTPS_PORT : FD_BAM_HTTP_PORT;
  int reg_rc = fd_bam_registry_take_url( ctx, tile->bam.url, url, is_ssl, ctx->server_tcp_port, NULL, 0UL );
  if( FD_UNLIKELY( reg_rc<0 ) ) FD_LOG_ERR(( "Rejected BAM registry URL `%s`", tile->bam.url ));
  if( reg_rc>0 ) {
    if( FD_UNLIKELY( tile->bam.sni[0] ) ) FD_LOG_WARNING(( "[tiles.bam.tls_domain_name] is ignored with a registry URL; nodes are verified by IP" ));
    fd_bam_tile_clear_dial( ctx );
    fd_bam_tile_ctrl_update_current( ctx );
    return;
  }
  char err[ FD_BAM_CTRL_ERR_MAX ];
  if( FD_UNLIKELY( fd_bam_tile_check_tls( ctx, is_ssl, err, sizeof(err) ) ) )
    FD_LOG_ERR(( "%s.  Install the system CA certificates, or set `[tiles.bam] tls_cert_verify = false` "
                 "to disable verification (insecure).", err ));
  fd_cstr_fini( fd_cstr_append_text( fd_cstr_init( ctx->server_fqdn ), url->host, url->host_len ) );
  ctx->server_fqdn_len = (ushort)url->host_len;

  char const * sni     = tile->bam.sni[0] ? tile->bam.sni           : url->host;
  ulong        sni_len = tile->bam.sni[0] ? strlen( tile->bam.sni ) : url->host_len;
  if( FD_UNLIKELY( sni_len>=sizeof(ctx->server_sni) || sni_len>=sizeof(ctx->tls->server_name) ) )
    FD_LOG_ERR(( "[tiles.bam.sni] exceeds BAM TLS name capacity" ));
  fd_cstr_fini( fd_cstr_append_text( fd_cstr_init( ctx->server_sni ), sni, sni_len ) );
  ctx->server_sni_len = (ushort)sni_len;
  ctx->is_ssl         = !!is_ssl;
  fd_bam_tile_ctrl_update_current( ctx );
}

static void
fd_bam_tls_keylog_line( fd_bam_tile_t * ctx,
                        char const *    label,
                        uchar const     client_random[ static 32 ],
                        uchar const *   secret,
                        ulong           secret_sz ) {
  char line[256];
  char * p = fd_cstr_init( line );
  p = fd_cstr_append_cstr( p, label );
  p = fd_hex_encode( p, client_random, 32UL );
  p = fd_cstr_append_char( p, ' ' );
  p = fd_hex_encode( p, secret, secret_sz );
  ulong line_len = (ulong)(p-line);
  fd_cstr_fini( p );
  struct iovec iovs[2] = {
    { .iov_base=(void *)line, .iov_len=line_len },
    { .iov_base=(void *)"\n", .iov_len=1UL }
  };
  if( FD_UNLIKELY( writev( ctx->keylog_fd, iovs, 2 ) != (long)(line_len+1UL) ) ) {
    FD_LOG_WARNING(( "write(keylog) failed (%i-%s)", errno, fd_io_strerror( errno ) ));
  }
}

static void
fd_bam_tls_keylog( void const * handshake,
                   void const * recv_secret,
                   void const * send_secret,
                   uint         encryption_level ) {
  fd_tlsrec_conn_t const * tls_conn = (fd_tlsrec_conn_t const *)(
      (ulong)handshake - offsetof(fd_tlsrec_conn_t, hs) );
  fd_bam_tile_t * ctx = (fd_bam_tile_t *)(
      (ulong)tls_conn - offsetof(fd_bam_tile_t, tls_conn) );
  fd_tls_estate_t const * hs = handshake;
  char const * client_label;
  char const * server_label;
  switch( encryption_level ) {
  case FD_TLS_LEVEL_HANDSHAKE:
    client_label = "CLIENT_HANDSHAKE_TRAFFIC_SECRET ";
    server_label = "SERVER_HANDSHAKE_TRAFFIC_SECRET ";
    break;
  case FD_TLS_LEVEL_APPLICATION:
    client_label = "CLIENT_TRAFFIC_SECRET_0 ";
    server_label = "SERVER_TRAFFIC_SECRET_0 ";
    break;
  default: return;
  }
  uchar const * client_secret = hs->base.server ? recv_secret : send_secret;
  uchar const * server_secret = hs->base.server ? send_secret : recv_secret;
  fd_bam_tls_keylog_line( ctx, client_label, hs->base.client_random, client_secret, 32UL );
  fd_bam_tls_keylog_line( ctx, server_label, hs->base.client_random, server_secret, 32UL );
}

static void
fd_bam_tile_init_tls( fd_bam_tile_t * ctx,
                      fd_topo_tile_t const * tile ) {
  fd_tls_t * tls = fd_tls_join( fd_tls_new( ctx->tls ) );
  uchar rng_key[ FD_CHACHA_KEY_SZ ];
  if( FD_UNLIKELY( !fd_rng_secure( rng_key, sizeof(rng_key) ) ) ) FD_LOG_CRIT(( "fd_rng_secure failed" ));
  fd_chacha_rng_init( ctx->tls_rng, rng_key, FD_CHACHA_RNG_ALGO_CHACHA8 );
  fd_memzero_explicit( rng_key, sizeof(rng_key) );
  tls->rng = ctx->tls_rng;
  if( FD_LIKELY( ctx->keylog_fd>=0 ) ) tls->secrets_fn = fd_bam_tls_keylog;
  static uchar const alpn[] = { 2, 'h', '2' };
  fd_memcpy( tls->alpn, alpn, sizeof(alpn) );
  tls->alpn_sz = sizeof(alpn);

  /* BAM's URL may switch to HTTPS or to a registry after sandbox
     entry, so load the system bundle for any URL.  A verified HTTPS URL
     and a registry URL need it (fd_bam_tile_check_tls,
     fd_bam_registry_take_url). */
  fd_x509_ca_store_load_system( ctx->ca_store );
  ctx->registry.cert_verify_cfg = !!tile->bam.tls_cert_verify;
  if( FD_LIKELY( tile->bam.tls_cert_verify ) ) tls->ca_store = ctx->ca_store;

  fd_tls_t * reg_tls = fd_tls_join( fd_tls_new( ctx->registry.tls ) );
  uchar reg_key[ FD_CHACHA_KEY_SZ ];
  if( FD_UNLIKELY( !fd_rng_secure( reg_key, sizeof(reg_key) ) ) ) FD_LOG_CRIT(( "fd_rng_secure failed" ));
  fd_chacha_rng_init( ctx->registry.rng, reg_key, FD_CHACHA_RNG_ALGO_CHACHA8 );
  fd_memzero_explicit( reg_key, sizeof(reg_key) );
  reg_tls->rng = ctx->registry.rng;
}

/* bam_topo_prop_obj returns the topology object named by the topo
   property name. */

static void *
bam_topo_prop_obj( fd_topo_t const * topo,
                   char const *      name ) {
  ulong obj_id = fd_pod_query_ulong( topo->props, name, ULONG_MAX );
  if( FD_UNLIKELY( obj_id==ULONG_MAX ) ) FD_LOG_ERR(( "Missing %s object", name ));
  return fd_topo_obj_laddr( topo, obj_id );
}

static void
privileged_init( fd_topo_t const *      topo,
                 fd_topo_tile_t const * tile ) {
  void * scratch = fd_topo_obj_laddr( topo, tile->tile_obj_id );

  FD_SCRATCH_ALLOC_INIT( l, scratch );
  fd_bam_tile_t * ctx         = FD_SCRATCH_ALLOC_APPEND( l, alignof(fd_bam_tile_t), sizeof(fd_bam_tile_t)                        );
  void *             grpc_mem    = FD_SCRATCH_ALLOC_APPEND( l, fd_grpc_client_align(),    fd_grpc_client_footprint( tile->bam.buf_sz ) );
  void *             probe_mem   = FD_SCRATCH_ALLOC_APPEND( l, fd_bam_registry_probe_align(), fd_bam_registry_probe_footprint() );
  ulong              pending_max = FD_BAM_VERIFY_OUT_DEPTH;
  void *             pending_mem = FD_SCRATCH_ALLOC_APPEND( l, bam_pending_txn_align(),    bam_pending_txn_footprint( pending_max )        );
  void *             decoded_multi_mem =
      FD_SCRATCH_ALLOC_APPEND( l, alignof(fd_bam_decoded_multi_batch_t), sizeof(fd_bam_decoded_multi_batch_t) );
  ulong              scratch_end = FD_SCRATCH_ALLOC_FINI( l, scratch_align() );

  if( FD_UNLIKELY( scratch_end - (ulong)scratch > scratch_footprint( tile ) ) ) {
    FD_LOG_CRIT(( "BAM tile scratch overflow" )); /* unreachable */
  }

  fd_bam_tile_ctx_defaults( ctx );
  ctx->registry.probe_mem = probe_mem;
  ctx->grpc_client_mem = grpc_mem;
  ctx->pending_txns    = bam_pending_txn_join( bam_pending_txn_new( pending_mem, pending_max ) );
  ctx->decoded_multi   = (fd_bam_decoded_multi_batch_t *)decoded_multi_mem;

  uchar const * public_key = fd_keyload_load( tile->bam.identity_key_path, 1 /* public key only */ );
  fd_memcpy( ctx->bam_identity_pubkey, public_key, 32UL );
  fd_base58_encode_32( public_key, NULL, ctx->bam_identity_pubkey_b58 );
  FD_LOG_NOTICE(( "BAM identity pubkey updated to %s", ctx->bam_identity_pubkey_b58 ));

  ctx->keylog_fd = tile->bam.key_log_path[0] ? open( tile->bam.key_log_path, O_WRONLY|O_APPEND|O_CREAT, 0600 ) : -1;
  if( FD_UNLIKELY( tile->bam.key_log_path[0] && ctx->keylog_fd<0 ) )
    FD_LOG_ERR(( "open(%s) failed (%i-%s)", tile->bam.key_log_path, errno, fd_io_strerror( errno ) ));

  /* Load trust roots before sandbox entry; set-bam can enable HTTPS later. */
  fd_bam_tile_init_tls( ctx, tile );

  if( FD_UNLIKELY( !fd_netdb_open_fds( ctx->netdb_fds ) ) ) FD_LOG_ERR(( "fd_netdb_open_fds failed" ));

  /* Random seeds for the header hashmap and the timing RNG */
  uint rng_seed;
  if( FD_UNLIKELY( !fd_rng_secure( &ctx->map_seed, sizeof(ulong) ) ||
                   !fd_rng_secure( &rng_seed,      sizeof(uint)  ) ) ) FD_LOG_CRIT(( "fd_rng_secure failed" ));
  FD_TEST( fd_rng_join( fd_rng_new( ctx->rng, rng_seed, 0UL ) ) );

  ctx->enabled = 1; /* the tile exists only if [tiles.bam.enabled] */
  ctx->dump_bam_mode = tile->bam.dump_bam_mode;
  ctx->configured_default_tpu = tile->bam.configured_default_tpu;

  ctx->fee_cfg = fd_memset( bam_topo_prop_obj( topo, "bam_fee_cfg" ), 0, sizeof(fd_bam_fee_cfg_t) );
  ctx->ctrl    = fd_memset( bam_topo_prop_obj( topo, "bam_ctrl"    ), 0, sizeof(fd_bam_ctrl_t)    ); /* FD_BAM_CTRL_STATE_IDLE */
  ctx->ctrl->enable         = ctx->enabled;
  ctx->ctrl->applied_enable = ctx->enabled;
  fd_cstr_ncpy( ctx->ctrl->url, tile->bam.url, sizeof( ctx->ctrl->url ) );
  fd_cstr_ncpy( ctx->ctrl->sni, tile->bam.sni, sizeof( ctx->ctrl->sni ) );
}

/* bam_out_link returns the tile's output link name, or an unwired
   output (mem NULL, idx ULONG_MAX) if there is none. */

static fd_bam_out_ctx_t
bam_out_link( fd_topo_t const *      topo,
              fd_topo_tile_t const * tile,
              char const *           name ) {
  ulong out_idx = fd_topo_find_tile_out_link( topo, tile, name, 0UL );
  if( FD_UNLIKELY( out_idx==ULONG_MAX ) ) return (fd_bam_out_ctx_t){ .idx = ULONG_MAX };
  fd_topo_link_t const * link = &topo->links[ tile->out_link_id[ out_idx ] ];
  fd_bam_out_ctx_t out = { .idx = out_idx, .mem = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp };
  out.chunk0 = fd_dcache_compact_chunk0( out.mem, link->dcache );
  out.wmark  = fd_dcache_compact_wmark ( out.mem, link->dcache, link->mtu );
  out.chunk  = out.chunk0;
  return out;
}

/* bam_in_link sets up *in for the input link at raw index raw_idx,
   which must be polled, and returns its stem in_idx. */

static ulong
bam_in_link( fd_topo_t const *      topo,
             fd_topo_tile_t const * tile,
             ulong                  raw_idx,
             fd_bam_in_ctx_t *      in ) {
  fd_topo_link_t const * link = &topo->links[ tile->in_link_id[ raw_idx ] ];
  if( FD_UNLIKELY( !tile->in_link_poll[ raw_idx ] ) ) FD_LOG_ERR(( "%s must be polled", link->name ));
  in->mem    = topo->workspaces[ topo->objs[ link->dcache_obj_id ].wksp_id ].wksp;
  in->chunk0 = fd_dcache_compact_chunk0( in->mem, link->dcache );
  in->wmark  = fd_dcache_compact_wmark ( in->mem, link->dcache, link->mtu );
  ulong in_idx = 0UL;
  for( ulong i=0UL; i<raw_idx; i++ ) in_idx += (ulong)!!tile->in_link_poll[ i ];
  return in_idx;
}

static void
unprivileged_init( fd_topo_t const *      topo,
                   fd_topo_tile_t const * tile ) {
  fd_bam_tile_t * ctx = fd_topo_obj_laddr( topo, tile->tile_obj_id );
  if( FD_UNLIKELY( tile->kind_id != 0 ) ) {
    FD_LOG_ERR(( "There can only be one bam tile" ));
  }

  fd_clock_tile_init( ctx->clock );
  ctx->waker_client_idx = tile->waker_client_idx;
  if( FD_UNLIKELY( tile->is_waker_client ) ) {
    FD_TEST( tile->waker_client_idx!=ULONG_MAX );
    ctx->waker_fseq = fd_fseq_join( fd_topo_obj_laddr( topo, tile->waker_fseq_obj_id ) );
    FD_TEST( ctx->waker_fseq );
  }

  fd_sleep_t * sleep = NULL;
  if( FD_UNLIKELY( topo->sleep_obj_id!=ULONG_MAX ) ) {
    sleep = fd_sleep_join( fd_topo_obj_laddr( topo, topo->sleep_obj_id ) );
    FD_TEST( sleep );
  }

  ulong sign_in_idx = fd_topo_find_tile_in_link( topo, tile, "sign_bam", tile->kind_id );
  if( FD_UNLIKELY( sign_in_idx == ULONG_MAX ) ) FD_LOG_ERR(( "Missing sign_bam link" ));
  fd_topo_link_t const * sign_in  = &topo->links[ tile->in_link_id[ sign_in_idx ] ];

  ulong sign_out_idx = fd_topo_find_tile_out_link( topo, tile, "bam_sign", tile->kind_id );
  if( FD_UNLIKELY( sign_out_idx == ULONG_MAX ) ) FD_LOG_ERR(( "Missing bam_sign link" ));
  fd_topo_link_t const * sign_out = &topo->links[ tile->out_link_id[ sign_out_idx ] ];

  if( FD_UNLIKELY( !fd_keyguard_client_join( fd_keyguard_client_new(
      ctx->keyguard_client,
      sign_out->mcache,
      sign_out->dcache,
      sign_in->mcache,
      sign_in->dcache,
      sign_out->mtu,
      sign_in->mtu,
      sleep,
      sign_out->id,
      fd_topo_find_link_consumer( topo, sign_out )
  ) ) ) ) {
    FD_LOG_ERR(( "fd_keyguard_client_join failed" )); /* unreachable */
  }

  ctx->keyswitch = fd_keyswitch_join( fd_topo_obj_laddr( topo, tile->id_keyswitch_obj_id ) );
  FD_TEST( ctx->keyswitch );

  ulong motor_in_idx  = fd_topo_find_tile_in_link( topo, tile, "motor_bam",    0UL );
  ulong leader_in_idx = fd_topo_find_tile_in_link( topo, tile, "pack_bam_ldr", 0UL );
  ulong result_in_idx = fd_topo_find_tile_in_link( topo, tile, "pack_bam_res", 0UL );
  if( FD_UNLIKELY( motor_in_idx==ULONG_MAX || leader_in_idx==ULONG_MAX || result_in_idx==ULONG_MAX ) )
    FD_LOG_ERR(( "Missing motor_bam, pack_bam_ldr or pack_bam_res link" ));
  ctx->motor_bam_in_idx       = bam_in_link( topo, tile, motor_in_idx,  &ctx->motor_result_in );
  ctx->pack_bam_leader_in_idx = bam_in_link( topo, tile, leader_in_idx, &ctx->pack_leader_in );
  ctx->pack_bam_result_in_idx = bam_in_link( topo, tile, result_in_idx, &ctx->pack_result_in );

  ulong replay_in_idx = fd_topo_find_tile_in_link( topo, tile, "replay_slot", 0UL );
  if( FD_LIKELY( replay_in_idx!=ULONG_MAX ) ) ctx->replay_in_idx = bam_in_link( topo, tile, replay_in_idx, &ctx->replay_in );

  ctx->verify_out = bam_out_link( topo, tile, "bam_verif" );
  if( FD_UNLIKELY( !ctx->verify_out.mem ) ) FD_LOG_ERR(( "Missing bam_verif link" ));
  ctx->shred_out  = bam_out_link( topo, tile, "bam_shred" );
  ctx->gossip_out = bam_out_link( topo, tile, "bam_gossip" );
  if( ctx->gossip_out.mem ) {
    ctx->bam_gossip_signed_fseq = fd_fseq_join( bam_topo_prop_obj( topo, "bam_gossip_signed" ) );
    FD_TEST( ctx->bam_gossip_signed_fseq );
  }
  ctx->out_cnt = tile->out_cnt;
  for( ulong i=0UL; i<tile->in_cnt; i++ ) ctx->polled_in_cnt += (ulong)!!tile->in_link_poll[ i ];

  /* Set socket receive buffer size */
  ulong so_rcvbuf = tile->bam.buf_sz;
  if( FD_UNLIKELY( so_rcvbuf < FD_BAM_GRPC_MIN_BUF_SZ ) )
    FD_LOG_ERR(( "Invalid [development.bam.buffer_size_kib]: must be at least %lu KiB",
                 FD_BAM_GRPC_MIN_BUF_SZ>>10 ));
  if( FD_UNLIKELY( so_rcvbuf > INT_MAX ) ) FD_LOG_ERR(( "Invalid [development.bam.buffer_size_kib]: too large" ));
  ctx->so_rcvbuf = (int)so_rcvbuf;

  /* Set idle ping timer */
  ctx->keepalive_interval = (long)tile->bam.keepalive_interval_nanos;

  ctx->bam_status_fseq = fd_fseq_join( bam_topo_prop_obj( topo, "bam_status" ) );
  ctx->bam_gen_fseq    = fd_fseq_join( bam_topo_prop_obj( topo, "bam_gen"    ) );
  FD_TEST( ctx->bam_status_fseq && ctx->bam_gen_fseq );

  /* Start disconnected so a late BAM connect transitions the flag to 1
     and wakes up peers waiting for the override. */
  fd_fseq_update( ctx->bam_status_fseq, 0UL );
  fd_fseq_update( ctx->bam_gen_fseq, (ulong)ctx->ownership_gen<<1 );
  ctx->pack_tile_id   = fd_topo_find_tile( topo, "pack",   0UL );
  ctx->bundle_tile_id = fd_topo_find_tile( topo, "bundle", 0UL );

  fd_bam_tile_parse_endpoint( ctx, tile );

  ctx->bam_status_recent = ctx->enabled
      ? FD_PLUGIN_MSG_BAM_UPDATE_STATUS_DISCONNECTED
      : FD_PLUGIN_MSG_BAM_UPDATE_STATUS_DISABLED;
  ctx->bam_status_counted = ctx->bam_status_recent;
  ctx->bam_status_logged = ctx->bam_status_recent;
  ctx->last_bam_status_log_nanos = fd_log_wallclock();

  ctx->grpc_client = fd_grpc_client_new( ctx->grpc_client_mem, &fd_bam_client_grpc_callbacks, ctx->grpc_metrics, ctx, tile->bam.buf_sz, ctx->map_seed );
  if( FD_UNLIKELY( !ctx->grpc_client ) ) {
    FD_LOG_CRIT(( "fd_grpc_client_new failed" )); /* unreachable */
  }
  fd_bam_registry_join_probe( ctx, ctx->map_seed+1UL );
  ctx->heap_wksp = fd_wksp_containing( ctx );
  fd_grpc_client_set_version( ctx->grpc_client, fd_version_cstr, strlen( fd_version_cstr ) );
  fd_grpc_client_set_authority( ctx->grpc_client, ctx->server_sni, ctx->server_sni_len, ctx->server_tcp_port );
  fd_grpc_client_set_https( ctx->grpc_client, ctx->is_ssl );

  fd_histf_new( ctx->metrics.builder_heartbeat_arrival_delta_nanos,
                FD_MHIST_MIN( BAM, BUILDER_HEARTBEAT_ARRIVAL_DELAY_NANOS ),
                FD_MHIST_MAX( BAM, BUILDER_HEARTBEAT_ARRIVAL_DELAY_NANOS ) );
  fd_histf_new( ctx->metrics.scheduler_pong_send_nanos,
      FD_MHIST_MIN( BAM, SCHEDULER_PONG_SEND_DURATION_NANOS ),
      FD_MHIST_MAX( BAM, SCHEDULER_PONG_SEND_DURATION_NANOS ) );
}

static ulong
populate_allowed_seccomp( fd_topo_t const *      topo,
                          fd_topo_tile_t const * tile,
                          ulong                  out_cnt,
                          struct sock_filter *   out ) {
  fd_bam_tile_t * ctx = fd_topo_obj_laddr( topo, tile->tile_obj_id );

  /* not a waker client in performance mode: no fd matches, epoll_ctl denied */
  uint epoll_inner_fd = tile->is_waker_client ? (uint)FD_WAKER_INNER_FD( tile->waker_client_idx ) : (uint)-1;
  uint epoll_outer_fd = tile->is_waker_client ? (uint)FD_WAKER_OUTER_FD : (uint)-1;

  populate_sock_filter_policy_fd_bam_tile(
      out_cnt, out,
      (uint)fd_log_private_logfile_fd(),
      (uint)ctx->keylog_fd,
      (uint)ctx->netdb_fds->etc_hosts,
      (uint)ctx->netdb_fds->etc_resolv_conf,
      epoll_inner_fd,
      epoll_outer_fd
  );
  return sock_filter_policy_fd_bam_tile_instr_cnt;
}

static ulong
populate_allowed_fds( fd_topo_t const *      topo,
                      fd_topo_tile_t const * tile,
                      ulong                  out_fds_cnt,
                      int *                  out_fds ) {
  fd_bam_tile_t * ctx = fd_topo_obj_laddr( topo, tile->tile_obj_id );

  if( FD_UNLIKELY( out_fds_cnt < 8UL ) ) FD_LOG_ERR(( "out_fds_cnt %lu", out_fds_cnt ));

  ulong out_cnt = 0UL;
  out_fds[ out_cnt++ ] = 2; /* stderr */
  if( FD_LIKELY( -1 != fd_log_private_logfile_fd() ) )
    out_fds[ out_cnt++ ] = fd_log_private_logfile_fd(); /* logfile */
  if( FD_LIKELY( ctx->netdb_fds->etc_hosts >= 0 ) )
    out_fds[ out_cnt++ ] = ctx->netdb_fds->etc_hosts;
  out_fds[ out_cnt++ ] = ctx->netdb_fds->etc_resolv_conf;
  if( FD_UNLIKELY( ctx->keylog_fd >= 0 ) )
    out_fds[ out_cnt++ ] = ctx->keylog_fd;
  if( FD_UNLIKELY( tile->is_waker_client ) ) {
    out_fds[ out_cnt++ ] = FD_WAKER_OUTER_FD;
    out_fds[ out_cnt++ ] = FD_WAKER_INNER_FD( tile->waker_client_idx );
  }
  return out_cnt;
}

#define STEM_CALLBACK_CONTEXT_TYPE  fd_bam_tile_t
#define STEM_CALLBACK_CONTEXT_ALIGN alignof(fd_bam_tile_t)

#define STEM_CALLBACK_DURING_HOUSEKEEPING fd_bam_tile_housekeeping
#define STEM_CALLBACK_NEXT_DEADLINE       next_deadline
#define STEM_CALLBACK_METRICS_WRITE       metrics_write
#define STEM_CALLBACK_BEFORE_CREDIT       before_credit
#define STEM_CALLBACK_CHECK_CREDIT        check_credit
#define STEM_CALLBACK_AFTER_CREDIT        after_credit
#define STEM_CALLBACK_DURING_FRAG         bam_during_frag
#define STEM_CALLBACK_AFTER_FRAG          bam_after_frag

#include "../stem/fd_stem.c"

fd_topo_run_tile_t fd_tile_bam = {
  .name                     = "bam",
  .populate_allowed_seccomp = populate_allowed_seccomp,
  .populate_allowed_fds     = populate_allowed_fds,
  .scratch_align            = scratch_align,
  .scratch_footprint        = scratch_footprint,
  .privileged_init          = privileged_init,
  .unprivileged_init        = unprivileged_init,
  .run                      = stem_run,
  .rlimit_file_cnt          = 64,
  .keep_host_networking     = 1,
  .allow_connect            = 1
};

/* Topology objects the BAM tile shares: bam_ctrl (read by replay) and
   bam_fee_cfg (read by pack). */

static ulong
bam_fixed_footprint( fd_topo_t const *     topo FD_FN_UNUSED,
                     fd_topo_obj_t const * obj ) {
  if( !strcmp( obj->name, "bam_ctrl" ) )    return sizeof(fd_bam_ctrl_t);
  if( !strcmp( obj->name, "bam_fee_cfg" ) ) return sizeof(fd_bam_fee_cfg_t);
  FD_LOG_ERR(( "unexpected BAM object type `%s`", obj->name ));
  return 0UL;
}

static ulong
bam_fixed_align( fd_topo_t const *     topo FD_FN_UNUSED,
                 fd_topo_obj_t const * obj ) {
  if( !strcmp( obj->name, "bam_ctrl" ) )    return alignof(fd_bam_ctrl_t);
  if( !strcmp( obj->name, "bam_fee_cfg" ) ) return alignof(fd_bam_fee_cfg_t);
  FD_LOG_ERR(( "unexpected BAM object type `%s`", obj->name ));
  return 0UL;
}

fd_topo_obj_callbacks_t fd_obj_cb_bam_ctrl = {
  .name      = "bam_ctrl",
  .footprint = bam_fixed_footprint,
  .align     = bam_fixed_align,
};

fd_topo_obj_callbacks_t fd_obj_cb_bam_fee_cfg = {
  .name      = "bam_fee_cfg",
  .footprint = bam_fixed_footprint,
  .align     = bam_fixed_align,
};
