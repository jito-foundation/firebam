#ifndef HEADER_fd_src_disco_bam_fd_bam_types_h
#define HEADER_fd_src_disco_bam_fd_bam_types_h

#include "../pack/fd_pack.h" /* FD_PACK_MAX_TXN_PER_BUNDLE */
#include "pb/bam_types.pb.h"
#include "../../util/net/fd_net_headers.h"
#include "../../flamenco/runtime/fd_runtime_err.h"

#define FD_BAM_ERR_MSG_BUNDLE_EXECUTION_FAILED  "bundle execution failed"

/* FD_BAM_MAX_PENDING_RESULTS is the bundle result queue depth, so long disconnects
 * don't drop SchedulerMessage payloads. */
#define FD_BAM_MAX_PENDING_RESULTS 2048U
/* FD_BAM_RESULT_LINK_DEPTH is the depth of the pack_bam_res and motor_bam
   links.  BAM consumes them unreliably so a stalled BAM tile never
   backpressures pack or motor; as in jito-solana, whose result
   try_send drops when its channel is full, an overrun drops results (counted
   in the link overrun metrics).  8x the BAM FIFO absorbs a stall of roughly
   a second at peak result rates for about 2 MiB per link. */
#define FD_BAM_RESULT_LINK_DEPTH   16384UL
/* FD_BAM_RESULTS_PER_MESSAGE is how many queued results are packed into a
   single MultipleAtomicTxnBatchResult.  BAM's validator service accepts at
   most 24 results per message, matching Jito-Solana's outbound batch limit.
   The gRPC client only accepts one message per TX ring drain, so the drain
   rate is messages/second, not results/second; batching multiplies result
   throughput by this factor. */
#define FD_BAM_RESULTS_PER_MESSAGE 24U
#define FD_BAM_MAX_TXN_PER_ATOMIC_BATCH             5U
/* Stem burst sizing is independent from scheduler message decode capacity. */
#define FD_BAM_FULL_ATOMIC_BATCHES_PER_STEM_BURST   8U
#define FD_BAM_MAX_ATOMIC_BATCHES_PER_MESSAGE       8U
#define FD_BAM_MAX_TXN_PER_MESSAGE                  ((ulong)FD_BAM_MAX_TXN_PER_ATOMIC_BATCH * (ulong)FD_BAM_MAX_ATOMIC_BATCHES_PER_MESSAGE)
#define FD_BAM_STEM_BURST                           ((ulong)FD_BAM_MAX_TXN_PER_ATOMIC_BATCH * (ulong)FD_BAM_FULL_ATOMIC_BATCHES_PER_STEM_BURST)
/* Must fit one maximum scheduler response.  test_bam_tile covers framing. */
#define FD_BAM_GRPC_MIN_BUF_SZ                      (256UL*1024UL)
/* BAM owns a separate verify-output ring so its buffering does not inherit the
   substantially larger TPU receive depth. */
#define FD_BAM_VERIFY_OUT_DEPTH                     1024UL
#define FD_BAM_BUNDLE_ERR_NONE            (0U)
#define FD_BAM_BUNDLE_ERR_DESER           (1U)

FD_STATIC_ASSERT( FD_BAM_MAX_TXN_PER_ATOMIC_BATCH <= FD_PACK_MAX_TXN_PER_BUNDLE,
                  bam_atomic_batch_limit_fits_pack_bundle );
FD_STATIC_ASSERT( sizeof(((fd_bam_pb_packet_t *)0)->data.bytes)==FD_TXN_MTU,
                  bam_packet_payload_matches_txn_mtu );
FD_STATIC_ASSERT( FD_BAM_MAX_TXN_PER_MESSAGE*FD_TXN_MTU<FD_BAM_GRPC_MIN_BUF_SZ,
                  bam_min_grpc_buffer_fits_max_payload_bytes );
FD_STATIC_ASSERT( FD_BAM_VERIFY_OUT_DEPTH>=FD_BAM_MAX_TXN_PER_MESSAGE,
                  bam_verify_out_depth_fits_max_message );
FD_STATIC_ASSERT( !(FD_BAM_VERIFY_OUT_DEPTH & (FD_BAM_VERIFY_OUT_DEPTH-1UL)),
                  bam_verify_out_depth_is_power_of_two );

/* ConfigResponse decode keeps at most this many shred receivers
   (fd_bam_client.c). */
#define FD_BAM_SHRED_SOCK_MAX          32UL

/* COMMIT_CANCELLED is the last TransactionErrorReason */
FD_STATIC_ASSERT( FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED <= UCHAR_MAX, bam_transaction_error_reason_fits_uchar );

typedef struct {
  uint  seq_id;            /* Node-generated identifier used for ordering and result correlation. All uint values are valid. */
  ushort scheduler_gen;    /* Internal BAM scheduler identity generation; not encoded on the protobuf wire. */
  ulong slot;              /* Slot associated with the batch. Executed bundles use the execution bank slot; not-committed results echo the scheduler max_schedule_slot. */
  uchar bundle_txn_cnt;    /* Declared transaction count from the scheduler, capped to FD_PACK_MAX_TXN_PER_BUNDLE. Also the number of per-transaction result entries populated below; consumers must only examine indices [0,bundle_txn_cnt). */
  _Bool execution_success; /* Batch committed flag. Set to true only when the whole batch is committed. Note: individual committed transactions can still have execution_success=false (fees-only / instruction error), encoded via TransactionCommittedResult.execution_success. */
  ushort scheduling_error; /* fd_bam_pb_scheduling_error_t reason code when the batch never scheduled; FD_BAM_SCHED_ERR_NONE when scheduling succeeded or the bundle executed. */
  uchar transaction_err[ FD_PACK_MAX_TXN_PER_BUNDLE ]; /* Per-transaction fd_bam_pb_transaction_error_reason_t for indices <bundle_txn_cnt. */
  uchar transaction_err_count; /* Number of transaction errors. 0 denotes success. */
  uint  consumed_cus    [ FD_PACK_MAX_TXN_PER_BUNDLE ]; /* Actual program execution CUs only, even when the bundle later reverts. 0 when the txn never executed. */
  ulong feepayer_balance_lamports[ FD_PACK_MAX_TXN_PER_BUNDLE ]; /* Fee payer post-balance per transaction. Only meaningful for committed results. */
  uint  loaded_accounts_data_size[ FD_PACK_MAX_TXN_PER_BUNDLE ]; /* Loaded accounts data size (bytes) per transaction. Only meaningful for committed results. */
  _Bool sanitize_success[ FD_PACK_MAX_TXN_PER_BUNDLE ];  /* Boolean sanitize outcome per transaction (true=passed bank sanitize, false=failed). When false, transaction_err typically reports SANITIZE_FAILURE. */
  uchar bundle_err;        /* FD_BAM_BUNDLE_ERR_* selector for bundle-level rejection prior to execution. */
  uchar deser_index;       /* Zero-based transaction index tied to the deserialization error; only valid when bundle_err==FD_BAM_BUNDLE_ERR_DESER. */
  uchar deser_reason;      /* fd_bam_pb_deserialization_error_reason_t enumerator for the failure reported by deser_index; only meaningful when bundle_err==FD_BAM_BUNDLE_ERR_DESER. */
} fd_bam_bundle_result_t;

typedef struct {
  ulong  slot;
  long   slot_end_ns;
  uint   slot_cu_budget_remaining;
  ushort tick;
  uchar  current_slot_has_bam_work; /* Latched once BAM work for the live leader slot arrives before slot end. */
} fd_bam_leader_state_t;

FD_STATIC_ASSERT( sizeof(fd_bam_leader_state_t)==24UL, fd_bam_leader_state_t );

FD_FN_PURE static inline _Bool
fd_bam_leader_state_eq( fd_bam_leader_state_t const * a,
                        fd_bam_leader_state_t const * b ) {
  return !!( a->slot                     == b->slot                     &&
             a->tick                     == b->tick                     &&
             a->slot_cu_budget_remaining == b->slot_cu_budget_remaining &&
             a->slot_end_ns              == b->slot_end_ns              &&
             a->current_slot_has_bam_work== b->current_slot_has_bam_work );
}

/* [development.bam] dump modes (fd_topo_tile_t bam/pack dump_bam_mode). */
#define FD_BAM_DEBUG_DUMP_MODE_OFF        0U
#define FD_BAM_DEBUG_DUMP_MODE_SLOT_FIRST 1U
#define FD_BAM_DEBUG_DUMP_MODE_ALL        2U

/* bam_status value while BAM owns the TPU.  Only the bam tile writes
   it (0 when inactive); it reads ULONG_MAX before BAM init. */
#define FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE (1UL<<0)

typedef struct {
  fd_ip4_port_t tpu;               /* TPU socket advertised by BAM (net order). */
  fd_ip4_port_t tpu_fwd;           /* TPU fwd socket advertised by BAM (net order). */
  ushort        version_client_id; /* ContactInfo version.client to advertise. */
} fd_bam_contact_update_t;

/* Gossip tile state for acknowledging BAM contact updates on the
   bam_gossip_signed fseq. */
typedef struct {
  ulong *                 signed_fseq; /* Latest BAM contact update signed and installed in Gossip CRDS. */
  ulong                   ack_target;  /* bam_gossip consumer sequence to acknowledge after signing. */
  fd_bam_contact_update_t expected;
  uchar                   ack_pending;
} fd_bam_gossip_contact_t;

typedef struct {
  uchar         shred_sock_cnt;                       /* Number of active BAM shred receivers. */
  fd_ip4_port_t shred_sock[ FD_BAM_SHRED_SOCK_MAX ]; /* BAM shred receivers in net order. */
} fd_bam_shred_update_t;

typedef struct {
  uchar builder_pubkey[ 32 ]; /* Decoded block builder pubkey */
  uint  builder_commission;   /* Block builder commission in percentage points (0-100) */
  uint  version;              /* Seqlock version; zero means no complete snapshot and bit 31 means write-in-progress. */
} fd_bam_fee_cfg_t;

#define FD_BAM_STEM_SIG_GOSSIP_UPDATE (0xAB) // randomly assigned
#define FD_BAM_STEM_SIG_SHRED_UPDATE  (0xAC) // randomly assigned

#define FD_BAM_SCHED_ERR_NONE            USHORT_MAX
#define FD_BAM_SCHED_ERR_POH_TIMEOUT     FD_BAM_PB_SCHEDULING_ERROR_POH_TIMEOUT
#define FD_BAM_SCHED_ERR_OUTSIDE_SLOT    FD_BAM_PB_SCHEDULING_ERROR_OUTSIDE_LEADER_SLOT
#define FD_BAM_SCHED_ERR_CONTAINER_FULL  FD_BAM_PB_SCHEDULING_ERROR_CONTAINER_FULL

static inline fd_bam_bundle_result_t
fd_bam_result_base( uint  seq_id,
                    ushort scheduler_gen,
                    ulong slot,
                    uchar txn_cnt ) {
  return (fd_bam_bundle_result_t) {
    .seq_id           = seq_id,
    .scheduler_gen    = scheduler_gen,
    .slot             = slot,
    .bundle_txn_cnt   = txn_cnt,
    .scheduling_error = FD_BAM_SCHED_ERR_NONE,
    .bundle_err       = FD_BAM_BUNDLE_ERR_NONE,
  };
}

static inline void
fd_bam_result_mark_sanitize_success( fd_bam_bundle_result_t * res,
                                     ulong                    idx ) {
  if( FD_LIKELY( idx<FD_PACK_MAX_TXN_PER_BUNDLE ) ) res->sanitize_success[ idx ] = 1U;
}

static inline void
fd_bam_result_mark_sanitize_success_all( fd_bam_bundle_result_t * res ) {
  for( uchar i=0U; i<res->bundle_txn_cnt; i++ ) res->sanitize_success[ i ] = 1U;
}

static inline void
fd_bam_result_set_txn_error( fd_bam_bundle_result_t *             res,
                             ulong                                idx,
                             fd_bam_pb_transaction_error_reason_t reason ) {
  if( FD_LIKELY( idx<FD_PACK_MAX_TXN_PER_BUNDLE ) ) res->transaction_err[ idx ] = (uchar)reason;
}

static inline void
fd_bam_result_add_txn_error( fd_bam_bundle_result_t *             res,
                             ulong                                idx,
                             fd_bam_pb_transaction_error_reason_t reason ) {
  if( FD_UNLIKELY( idx>=FD_PACK_MAX_TXN_PER_BUNDLE ) ) return;
  fd_bam_result_set_txn_error( res, idx, reason );
  res->transaction_err_count++;
}

static inline void
fd_bam_result_mark_not_committed_txn_error( fd_bam_bundle_result_t *             res,
                                            ulong                                idx,
                                            fd_bam_pb_transaction_error_reason_t reason ) {
  res->execution_success = 0U;
  if( FD_LIKELY( res->transaction_err_count!=res->bundle_txn_cnt ) ) {
    for( uchar i=0U; i<res->bundle_txn_cnt; i++ )
      fd_bam_result_set_txn_error( res, i, FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED );
    res->transaction_err_count = res->bundle_txn_cnt;
  }
  fd_bam_result_set_txn_error( res, idx, reason );
}

static inline fd_bam_pb_transaction_error_reason_t
fd_bam_txn_err_from_pack_insert( int pack_rc ) {
  switch( pack_rc ) {
  case FD_PACK_INSERT_REJECT_UNAFFORDABLE:     return FD_BAM_PB_TRANSACTION_ERROR_REASON_INSUFFICIENT_FUNDS_FOR_FEE;
  case FD_PACK_INSERT_REJECT_ADDR_LUT:         return FD_BAM_PB_TRANSACTION_ERROR_REASON_ADDRESS_LOOKUP_TABLE_NOT_FOUND;
  case FD_PACK_INSERT_REJECT_TOO_LARGE:        return FD_BAM_PB_TRANSACTION_ERROR_REASON_WOULD_EXCEED_MAX_BLOCK_COST_LIMIT;
  case FD_PACK_INSERT_REJECT_ACCOUNT_CNT:      return FD_BAM_PB_TRANSACTION_ERROR_REASON_TOO_MANY_ACCOUNT_LOCKS;
  case FD_PACK_INSERT_REJECT_DUPLICATE_ACCT:   return FD_BAM_PB_TRANSACTION_ERROR_REASON_ACCOUNT_LOADED_TWICE;
  case FD_PACK_INSERT_REJECT_ESTIMATION_FAIL:
  case FD_PACK_INSERT_REJECT_BUNDLE_BLACKLIST:
  case FD_PACK_INSERT_REJECT_ACCT_BLOCKLIST:   return FD_BAM_PB_TRANSACTION_ERROR_REASON_SANITIZE_FAILURE;
  default:                                     return FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED;
  }
}

/* FD_RUNTIME_TXN_ERR_* codes in [-37,-2] are Agave TransactionError
   indices negated and minus one, and BAM's TransactionErrorReason uses
   the same indices.  The nonce codes refine BLOCKHASH_NOT_FOUND. */

FD_STATIC_ASSERT( -1-FD_RUNTIME_TXN_ERR_ACCOUNT_LOADED_TWICE==FD_BAM_PB_TRANSACTION_ERROR_REASON_ACCOUNT_LOADED_TWICE &&
                  -1-FD_RUNTIME_TXN_ERR_UNBALANCED_TRANSACTION==FD_BAM_PB_TRANSACTION_ERROR_REASON_UNBALANCED_TRANSACTION,
                  bam_txn_err_matches_runtime_err );

static inline fd_bam_pb_transaction_error_reason_t
fd_bam_txn_err_from_runtime_err( int err ) {
  if( FD_LIKELY( err>=FD_RUNTIME_TXN_ERR_UNBALANCED_TRANSACTION && err<=FD_RUNTIME_TXN_ERR_ACCOUNT_LOADED_TWICE ) )
    return (fd_bam_pb_transaction_error_reason_t)( -1-err );
  if( err>=FD_RUNTIME_TXN_ERR_BLOCKHASH_FAIL_WRONG_NONCE && err<=FD_RUNTIME_TXN_ERR_BLOCKHASH_NONCE_ALREADY_ADVANCED )
    return FD_BAM_PB_TRANSACTION_ERROR_REASON_BLOCKHASH_NOT_FOUND;
  return FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED;
}

#endif /* HEADER_fd_src_disco_bam_fd_bam_types_h */
