#define _GNU_SOURCE

#if !FD_HAS_HOSTED
#error "This target requires FD_HAS_HOSTED"
#endif

#include "fd_bam_tile.h"
#include "fd_bam_tile_private.h"
#include "fuzz_bam_pipeline_stage.h"
#include "../tiles.h"
#include "../pack/fd_pack_cost.h"
#include "test_bam_common.c"
#include <errno.h>
#include <limits.h>
#include <sys/mman.h>

static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0UL ) ] __attribute__((aligned( FD_METRICS_ALIGN )));

FD_IMPORT_BINARY( bam_fuzz_txn1, "src/ballet/txn/fixtures/transaction1.bin" );
FD_IMPORT_BINARY( bam_fuzz_txn4, "src/ballet/txn/fixtures/transaction4.bin" );
FD_IMPORT_BINARY( bam_fuzz_txn6, "src/ballet/txn/fixtures/transaction6.bin" );
FD_IMPORT_BINARY( bam_fuzz_v1_4096, "src/disco/bam/fixtures/bam_txn_v1_4096.bin" );
FD_IMPORT_BINARY( bam_fuzz_pack_txn1, "src/disco/pack/fixtures/txn1.bin" );
FD_IMPORT_BINARY( bam_fuzz_pack_txn3, "src/disco/pack/fixtures/txn3.bin" );
FD_IMPORT_BINARY( bam_fuzz_pack_txn4, "src/disco/pack/fixtures/txn4.bin" );
FD_IMPORT_BINARY( bam_fuzz_pack_txn5, "src/disco/pack/fixtures/txn5.bin" );
FD_IMPORT_BINARY( bam_fuzz_pack_txn6, "src/disco/pack/fixtures/txn6.bin" );
FD_IMPORT_BINARY( bam_fuzz_pack_txn7, "src/disco/pack/fixtures/txn7.bin" );
FD_IMPORT_BINARY( bam_fuzz_alut_txn, "src/ballet/txn/fixtures/transaction2.bin" );

/* Stateful BAM pipeline fuzzer.  Stages exercise the real BAM scheduler
   protobuf decode, pending transaction queue, bam_verif publication,
   verify/dedup/resolv tile callbacks (BAM_FUZZ_VERIFY_CNT verify tiles
   taking bam_verif round robin and dedup restoring its order, after a
   per-input lag of frags), pack tile callbacks through
   pack_execle and pack_bam_*, execle tile callbacks through native
   Firedancer runtime execution, durable feedback queue, and outbound
   scheduler protobuf result encoding.  It has no model oracle.
   Scheduler transactions are real signature-valid fixture bytes,
   except for members an input poisons (see bam_fuzz_poison_t): a batch
   only ever delivered with one must not commit.

   An input is a sequence of 4 byte events of which only the first
   BAM_FUZZ_MAX_EVENTS count, so run it with -max_len=512:

     make -j BUILDDIR=clang-fuzz-asan CC=clang EXTRAS="fuzz asan" fuzz_bam_pipeline_stateful
     build/clang-fuzz-asan/fuzz-test/fuzz_bam_pipeline_stateful -max_len=512 corpus/fuzz_bam_pipeline_stateful

   With EXTRAS="fuzz deepasan" (BUILDDIR=clang-fuzz-deepasan) ASan also
   flags workspace memory that is not allocated, but an input takes
   about 0.2 s instead of 30 ms: a workspace free poisons the whole
   free region it merges into, gigabytes once svm-mini's account cache
   is freed, so execle is freed last.  The workspace is demand-paged
   anonymous memory and needs no huge pages. */

typedef enum {
  BAM_EVT_SEND_BATCH           = 0,
  BAM_EVT_REPLAY               = 1,
  BAM_EVT_DUP_SEQ              = 2,
  BAM_EVT_NEW_SEQ_SAME_PAYLOAD = 3,
  BAM_EVT_ADVANCE_SLOT         = 4,
  BAM_EVT_LEADER_OFF           = 5,
  BAM_EVT_LEADER_ON            = 6,
  BAM_EVT_DISCONNECT           = 7,
  BAM_EVT_RECONNECT            = 8,
  BAM_EVT_RESULT_BURST         = 9,
  BAM_EVT_DRAIN_QUEUE          = 10,
  BAM_EVT_PACK_CONFIG          = 11,
  BAM_EVT_POISON_MEMBER        = 12,
  BAM_EVT_OPTIMISTIC_SLOT      = 13,
  BAM_EVT_RESOLVE_PARENT       = 14
} bam_evt_kind_t;

/* Corpus records are fixed 4-byte events: kind, a, b, c.  The kind byte is a
   literal bam_evt_kind_t; invalid kinds are ignored instead of remapped.

   BAM_EVT_PACK_CONFIG sets pack's options for the whole input, as the
   config file does for a run, wherever it appears: the last one wins.
   Bit 0 of a selects the perf strategy over balanced, bit 1 turns off
   use_consumed_cus, bit 2 turns on the tip crank and bit 3 leaves the
   tip programs out of the bank (bam_fuzz_pack_cfg_t).  Without one,
   pack runs perf with use_consumed_cus, which BAM requires, and without
   the crank.  Turning use_consumed_cus off is a configuration that
   fd_config_validate rejects with BAM, kept as robustness coverage.

   BAM_EVT_POISON_MEMBER sets member b%txn_cnt of the last batch's
   batch c%batch_cnt to bam_fuzz_poison_t a (a larger a is ignored) and
   resends the last batch under new seq_ids.  The poison stays with the
   batch for later replays.

   BAM_EVT_OPTIMISTIC_SLOT is a BAM_EVT_ADVANCE_SLOT to a leader slot
   whose parent is unconfirmed (fast leader handover), so pack must hold
   BAM work.  BAM_EVT_RESOLVE_PARENT resolves the parent as a&3 says
   (BAM_FUZZ_PARENT_*), after the slot's end time if b&1.  It does
   nothing in any other slot. */

#define BAM_EVT_KIND_CNT 15U
#define BAM_FUZZ_MAX_EVENTS 128UL
#define BAM_FUZZ_MAX_BATCHES FD_BAM_FULL_ATOMIC_BATCHES_PER_STEM_BURST
#define BAM_FUZZ_PB_BUF_SZ  (64UL*1024UL)

/* Every input peaks at 5.35 GB of workspace, 4.9 GiB of it svm-mini's
   (its account cache alone takes 4 GiB), and touches about 120 MB. */
#define BAM_FUZZ_WKSP_FOOTPRINT (8UL<<30)

/* Forcing a result drop fills the result FIFO, and every forced result
   is later flushed through the result encoder.  An input that empties
   and refills the FIFO on every event would spend tens of seconds on
   the same paths, so an input forces at most this many results. */
#define BAM_FUZZ_FORCED_RESULT_MAX (4UL*FD_BAM_MAX_PENDING_RESULTS)

/* Replay gives pack each leader slot's CU limit, at least
   FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND, and pack reports what is left
   of it to BAM as the slot's CU budget.  BAM_EVT_ADVANCE_SLOT picks a
   limit up to FD_PACK_MAX_COST_PER_BLOCK_UPPER_BOUND in 255 steps. */
#define BAM_FUZZ_SLOT_CU_LIMIT      ((uint)FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND)
#define BAM_FUZZ_SLOT_CU_LIMIT_STEP ((uint)( ( FD_PACK_MAX_COST_PER_BLOCK_UPPER_BOUND-FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND )/255UL ))

#define BAM_FUZZ_VERIFY_CNT (3UL)

#define BAM_FUZZ_MOTOR_BAM_IN_IDX (3UL)
static fd_wksp_t * g_bam_fuzz_wksp;
static long        g_bam_fuzz_now = 1L;

long
fd_bam_now( void ) {
  return g_bam_fuzz_now;
}

uchar const *
bam_fuzz_fixture( ulong   idx,
                  ulong * sz ) {
  uchar const * const payloads[ BAM_FUZZ_FIXTURE_CNT+1UL ] = {
    bam_fuzz_txn1, bam_fuzz_txn4, bam_fuzz_pack_txn1, bam_fuzz_pack_txn3, bam_fuzz_pack_txn4,
    bam_fuzz_pack_txn5, bam_fuzz_txn6, bam_fuzz_pack_txn6, bam_fuzz_pack_txn7, bam_fuzz_v1_4096,
  };
  ulong const sizes[ BAM_FUZZ_FIXTURE_CNT+1UL ] = {
    bam_fuzz_txn1_sz, bam_fuzz_txn4_sz, bam_fuzz_pack_txn1_sz, bam_fuzz_pack_txn3_sz, bam_fuzz_pack_txn4_sz,
    bam_fuzz_pack_txn5_sz, bam_fuzz_txn6_sz, bam_fuzz_pack_txn6_sz, bam_fuzz_pack_txn7_sz, bam_fuzz_v1_4096_sz,
  };
  *sz = sizes[ idx ];
  return payloads[ idx ];
}

static fd_wksp_t *
bam_fuzz_wksp_new_lazy( ulong footprint ) {
  footprint = fd_ulong_align_up( footprint, FD_SHMEM_NORMAL_PAGE_SZ );
  void * mem = mmap( NULL, footprint, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0 );
  if( FD_UNLIKELY( mem==MAP_FAILED ) ) {
    FD_LOG_ERR(( "mmap(NULL,%lu KiB,PROT_READ|PROT_WRITE,MAP_PRIVATE|MAP_ANONYMOUS) failed (%i-%s)",
                 footprint>>10, errno, fd_io_strerror( errno ) ));
  }
#ifdef MADV_NOHUGEPAGE
  /* Sparse touches of this lazy workspace can fault in whole huge pages
     under THP=always, increasing RSS severalfold.  Advice is best effort. */
  if( FD_UNLIKELY( madvise( mem, footprint, MADV_NOHUGEPAGE ) ) ) {
    FD_LOG_WARNING(( "madvise(MADV_NOHUGEPAGE) failed (%i-%s)", errno, fd_io_strerror( errno ) ));
  }
#endif

  return test_bam_wksp_join_anonymous( mem, footprint, "bam-pipeline-fuzz" );
}

/* bam_fuzz_result_set holds the (scheduler_gen, slot, seq_id) of every
   result in the shadow FIFO, so a push checks for a duplicate in O(1).
   Bit 63 is set in every key, so no key is the null key. */

typedef struct { uint128 key; } bam_fuzz_result_set_t;

#define BAM_FUZZ_RESULT_SET_LG_SLOT_CNT (12)
#define MAP_NAME              bam_fuzz_result_set
#define MAP_T                 bam_fuzz_result_set_t
#define MAP_KEY_T             uint128
#define MAP_LG_SLOT_CNT       BAM_FUZZ_RESULT_SET_LG_SLOT_CNT
#define MAP_KEY_NULL          ((uint128)0)
#define MAP_KEY_INVAL(k)      (!(k))
#define MAP_KEY_EQUAL(k0,k1)  ((k0)==(k1))
#define MAP_KEY_EQUAL_IS_SLOW 0
#define MAP_KEY_HASH(k)       ((uint)fd_ulong_hash( (ulong)(k) ^ fd_ulong_hash( (ulong)((k)>>64) ) ))
#define MAP_MEMOIZE           0
#include "../../util/tmpl/fd_map.c"

FD_STATIC_ASSERT( 2UL*FD_BAM_MAX_PENDING_RESULTS<=(1UL<<BAM_FUZZ_RESULT_SET_LG_SLOT_CNT), result_set_sz );

static inline uint128
bam_fuzz_result_key( fd_bam_bundle_result_t const * res ) {
  return ( (uint128)res->slot<<64 ) | ( 1UL<<63 ) | ( (ulong)res->scheduler_gen<<32 ) | (ulong)res->seq_id;
}

/* A poisoned member is caught before execution, each kind at the stage
   named, and fails its batch. */

typedef enum {
  BAM_FUZZ_POISON_NONE    = 0,
  BAM_FUZZ_POISON_BAD_SIG = 1, /* its fixture with a signature bit flipped: verify */
  BAM_FUZZ_POISON_DUP     = 2, /* a copy of the member before it (member 0: after it): dedup */
  BAM_FUZZ_POISON_VOTE    = 3, /* a simple vote: BAM ingress */
  BAM_FUZZ_POISON_JUNK    = 4, /* the first half of its fixture, which does not parse: verify */
  BAM_FUZZ_POISON_ALUT    = 5  /* a txn loading from lookup tables that do not exist: resolv */
} bam_fuzz_poison_t;

#define BAM_FUZZ_POISON_CNT 6U

typedef struct {
  uint  seq_id;
  ulong max_schedule_slot;
  uchar txn_cnt;
  uchar revert_on_error;
  uint  payload_seed[ FD_BAM_MAX_TXN_PER_ATOMIC_BATCH ];
  uchar poison      [ FD_BAM_MAX_TXN_PER_ATOMIC_BATCH ]; /* bam_fuzz_poison_t */
} bam_fuzz_batch_spec_t;

/* bam_fuzz_sent_set holds, keyed by seq_id+1, every batch delivered and
   whether it was ever delivered without a poisoned member: a seq_id can
   be reused (BAM_EVT_DUP_SEQ), in either order.  An event delivers at
   most BAM_FUZZ_MAX_BATCHES batches under seq_ids not seen before, so
   the set stays at most half full. */

typedef struct {
  ulong key;
  int   clean;
} bam_fuzz_sent_set_t;

#define BAM_FUZZ_SENT_SET_LG_SLOT_CNT (11)
#define MAP_NAME        bam_fuzz_sent_set
#define MAP_T           bam_fuzz_sent_set_t
#define MAP_LG_SLOT_CNT BAM_FUZZ_SENT_SET_LG_SLOT_CNT
#define MAP_MEMOIZE     0
#include "../../util/tmpl/fd_map.c"

FD_STATIC_ASSERT( 2UL*BAM_FUZZ_MAX_EVENTS*BAM_FUZZ_MAX_BATCHES<=(1UL<<BAM_FUZZ_SENT_SET_LG_SLOT_CNT), sent_set_sz );

typedef struct {
  test_bam_env_t      env[1];
  fd_bam_tile_t *     state;   /* == env->state */
  bam_fuzz_link_t     bam_out; /* BAM tile -> verify */

  bam_fuzz_verify_t * verify[ BAM_FUZZ_VERIFY_CNT ];
  bam_fuzz_dedup_t *  dedup;
  bam_fuzz_resolv_t * resolv;
  bam_fuzz_pack_t *   pack;
  bam_fuzz_execle_t * execle;
  bam_fuzz_pack_cfg_t pack_cfg[1];
  bam_fuzz_link_t     verify_out[ BAM_FUZZ_VERIFY_CNT ][ BAM_FUZZ_OUT_MAX ];
  bam_fuzz_link_t     dedup_out [ BAM_FUZZ_OUT_MAX ];
  bam_fuzz_link_t     resolv_out[ BAM_FUZZ_OUT_MAX ];
  bam_fuzz_link_t     pack_out  [ BAM_FUZZ_OUT_MAX ];
  bam_fuzz_link_t     execle_out[ BAM_FUZZ_OUT_MAX ];
  ulong *             pack_execle_busy_fseq;

  ulong verify_pub [ BAM_FUZZ_VERIFY_CNT ]; /* Frags verify tile i published */
  ulong verify_took[ BAM_FUZZ_VERIFY_CNT ]; /* Of those, frags dedup took */
  ulong dedup_took;                         /* BAM frags dedup took */
  ulong dedup_lag;                          /* bam_verif frags per dedup pump */

  uint next_seq;
  ulong current_slot;
  ulong optimistic_slot; /* The slot that starts on an unconfirmed parent, 0 if none */
  fd_bam_leader_state_t leader_state;

  bam_fuzz_batch_spec_t last_batch[ BAM_FUZZ_MAX_BATCHES ];
  ulong                 last_batch_cnt;
  uchar                 has_last_batch;

  fd_bam_bundle_result_t durable_results[ FD_BAM_MAX_PENDING_RESULTS ];
  ushort durable_results_head;
  ushort durable_results_tail;
  ushort durable_results_depth;
  bam_fuzz_result_set_t  durable_result_set[ 1UL<<BAM_FUZZ_RESULT_SET_LG_SLOT_CNT ];
  bam_fuzz_sent_set_t    sent_set          [ 1UL<<BAM_FUZZ_SENT_SET_LG_SLOT_CNT ];

  uint observed_outside_slot;
  uint observed_txn_error;
  uint observed_result_drop;
  ulong execle_output_cnt;
  ulong forced_result_cnt;

  uint   txn_error_checkpoint_first_seq;
  ulong  txn_error_checkpoint_slot;
  ushort txn_error_checkpoint_gen;
  uchar  txn_error_checkpoint_cnt;
} bam_fuzz_state_t;

static void
bam_fuzz_ensure_scheduler_stream( bam_fuzz_state_t * f ) {
  fd_bam_tile_t * state = f->state;
  if( FD_LIKELY( state->bam_stream && state->bam_stream_live ) ) return;

  test_bam_env_mock_conn( f->env );
  test_bam_prepare_scheduler_stream( state );
  test_bam_keepalive_sync( state, g_bam_fuzz_now );
  test_bam_send_scheduler_heartbeat( state, (ulong)fd_long_max( g_bam_fuzz_now/1000L, 0L ) );
}

static void
bam_fuzz_assert_result_summary_eq( fd_bam_bundle_result_t const * actual,
                                   fd_bam_bundle_result_t const * expected ) {
  FD_TEST( actual->seq_id                == expected->seq_id );
  FD_TEST( actual->scheduler_gen         == expected->scheduler_gen );
  FD_TEST( actual->slot                  == expected->slot );
  FD_TEST( actual->bundle_txn_cnt        == expected->bundle_txn_cnt );
  FD_TEST( actual->execution_success     == expected->execution_success );
  FD_TEST( actual->scheduling_error      == expected->scheduling_error );
  FD_TEST( actual->bundle_err            == expected->bundle_err );
  FD_TEST( actual->deser_index           == expected->deser_index );
  FD_TEST( actual->deser_reason          == expected->deser_reason );
  FD_TEST( actual->transaction_err_count == expected->transaction_err_count );
  for( uchar i=0U; i<expected->bundle_txn_cnt; i++ ) {
    FD_TEST( actual->sanitize_success[ i ]             == expected->sanitize_success[ i ] );
    FD_TEST( actual->transaction_err[ i ]              == expected->transaction_err[ i ] );
    FD_TEST( actual->consumed_cus[ i ]                 == expected->consumed_cus[ i ] );
    FD_TEST( actual->feepayer_balance_lamports[ i ]    == expected->feepayer_balance_lamports[ i ] );
    FD_TEST( actual->loaded_accounts_data_size[ i ]    == expected->loaded_accounts_data_size[ i ] );
  }
}

static void
bam_fuzz_shadow_push_result( bam_fuzz_state_t *              f,
                             fd_bam_bundle_result_t const * res ) {
  FD_TEST( f->durable_results_depth < FD_BAM_MAX_PENDING_RESULTS );
  /* No result is queued twice: fails on a key already pending */
  FD_TEST( bam_fuzz_result_set_insert( f->durable_result_set, bam_fuzz_result_key( res ) ) );

  if( FD_UNLIKELY( res->scheduling_error==FD_BAM_SCHED_ERR_OUTSIDE_SLOT ) ) f->observed_outside_slot = 1U;
  if( FD_UNLIKELY( res->transaction_err_count ) ) {
    for( uchar i=0U; i<res->bundle_txn_cnt; i++ ) {
      if( FD_UNLIKELY( res->transaction_err[ i ]!=FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED ) ) {
        if( FD_LIKELY( !f->txn_error_checkpoint_cnt ) ||
            FD_UNLIKELY( res->slot==f->txn_error_checkpoint_slot &&
                         res->scheduler_gen==f->txn_error_checkpoint_gen &&
                         (uint)(res->seq_id-f->txn_error_checkpoint_first_seq)<f->txn_error_checkpoint_cnt ) )
          f->observed_txn_error = 1U;
      }
    }
  }

  f->durable_results[ f->durable_results_tail ] = *res;
  f->durable_results_tail = (ushort)(( f->durable_results_tail + 1U ) % FD_BAM_MAX_PENDING_RESULTS);
  f->durable_results_depth = (ushort)( f->durable_results_depth + 1U );
}

/* bam_fuzz_shadow_pop_results removes the cnt oldest shadow results. */

static void
bam_fuzz_shadow_pop_results( bam_fuzz_state_t * f,
                             uint               cnt ) {
  FD_TEST( cnt<=f->durable_results_depth );
  for( uint i=0U; i<cnt; i++ ) {
    fd_bam_bundle_result_t const * res = &f->durable_results[ f->durable_results_head ];
    bam_fuzz_result_set_t * ele = bam_fuzz_result_set_query( f->durable_result_set, bam_fuzz_result_key( res ), NULL );
    FD_TEST( ele );
    bam_fuzz_result_set_remove( f->durable_result_set, ele );
    f->durable_results_head  = (ushort)(( (uint)f->durable_results_head + 1U ) % FD_BAM_MAX_PENDING_RESULTS);
    f->durable_results_depth = (ushort)( f->durable_results_depth - 1U );
  }
}

/* bam_fuzz_assert_shadow_bounds checks the FIFO's depth and tail
   against the shadow FIFO. */

static void
bam_fuzz_assert_shadow_bounds( bam_fuzz_state_t const * f ) {
  fd_bam_tile_t const * state = f->state;
  FD_TEST( state->feedback_queue_depth <= FD_BAM_MAX_PENDING_RESULTS );
  FD_TEST( state->bam_results_head     <  FD_BAM_MAX_PENDING_RESULTS );
  FD_TEST( state->feedback_queue_depth==f->durable_results_depth );

  ushort expected_tail = (ushort)(((uint)state->bam_results_head +
                                   (uint)state->feedback_queue_depth) %
                                  FD_BAM_MAX_PENDING_RESULTS);
  FD_TEST( state->bam_results_tail==expected_tail );
}

/* bam_fuzz_assert_shadow_queue checks the whole FIFO against the
   shadow FIFO, entry by entry. */

static void
bam_fuzz_assert_shadow_queue( bam_fuzz_state_t const * f ) {
  fd_bam_tile_t const * state = f->state;
  bam_fuzz_assert_shadow_bounds( f );

  for( ushort i=0U; i<f->durable_results_depth; i++ ) {
    ushort state_idx = (ushort)(((uint)state->bam_results_head + (uint)i) % FD_BAM_MAX_PENDING_RESULTS);
    ushort shadow_idx = (ushort)(((uint)f->durable_results_head + (uint)i) % FD_BAM_MAX_PENDING_RESULTS);
    bam_fuzz_assert_result_summary_eq( &state->bam_results[ state_idx ],
                                       &f->durable_results[ shadow_idx ] );
  }
}

/* Mirrors the results a scheduler message appended into the shadow
   FIFO, checking only the bounds, as bam_fuzz_check_enqueue does. */

static void
bam_fuzz_mirror_queue_growth( bam_fuzz_state_t * f,
                              ushort             depth_before,
                              ushort             tail_before ) {
  fd_bam_tile_t const * state = f->state;
  FD_TEST( state->feedback_queue_depth>=depth_before );

  ushort added = (ushort)( state->feedback_queue_depth - depth_before );
  for( ushort i=0U; i<added; i++ ) {
    ushort state_idx = (ushort)(((uint)tail_before + (uint)i) % FD_BAM_MAX_PENDING_RESULTS);
    bam_fuzz_shadow_push_result( f, &state->bam_results[ state_idx ] );
  }
  bam_fuzz_assert_shadow_bounds( f );
}

/* Checks a single new result's enqueue against the FIFO state from
   before it: dropped when the FIFO was full, else appended verbatim and
   mirrored into the shadow FIFO.  Only the new tail is checked, so
   filling the FIFO stays linear; the entries before it are checked
   whole at the end of every event and wherever the FIFO drains. */

static void
bam_fuzz_check_enqueue( bam_fuzz_state_t *             f,
                        ushort                         depth_before,
                        ushort                         tail_before,
                        ulong                          drops_before,
                        fd_bam_bundle_result_t const * res ) {
  fd_bam_tile_t const * state = f->state;
  if( FD_UNLIKELY( depth_before>=FD_BAM_MAX_PENDING_RESULTS ) ) {
    FD_TEST( state->feedback_queue_depth==depth_before );
    FD_TEST( state->bam_results_tail==tail_before );
    FD_TEST( state->metrics.feedback_results_dropped_cnt==drops_before+1UL );
    f->observed_result_drop = 1U;
    return;
  }

  FD_TEST( state->metrics.feedback_results_dropped_cnt==drops_before );
  FD_TEST( state->feedback_queue_depth==(ushort)( depth_before+1U ) );
  FD_TEST( state->bam_results_tail==(ushort)(( (uint)tail_before+1U ) % FD_BAM_MAX_PENDING_RESULTS) );
  bam_fuzz_assert_result_summary_eq( &state->bam_results[ tail_before ], res );
  bam_fuzz_shadow_push_result( f, res );
  bam_fuzz_assert_shadow_bounds( f );
}

/* bam_fuzz_link_frag returns the frag published at seq on link after
   checking its size and chunk bounds. */

static fd_frag_meta_t const *
bam_fuzz_link_frag( bam_fuzz_link_t const * link,
                    ulong                   seq,
                    ulong                   min_sz,
                    ulong                   max_sz ) {
  fd_frag_meta_t const * meta = link->mcache + fd_mcache_line_idx( seq, link->depth );
  FD_TEST( meta->sz>=min_sz );
  FD_TEST( meta->sz<=max_sz );
  FD_TEST( meta->chunk>=link->chunk0 );
  FD_TEST( meta->chunk<=link->wmark );
  return meta;
}

static fd_txn_m_t const *
bam_fuzz_link_txnm( bam_fuzz_link_t const *  link,
                    ulong                    seq,
                    ulong                    max_sz,
                    fd_frag_meta_t const **  meta_out ) {
  fd_frag_meta_t const * meta = *meta_out = bam_fuzz_link_frag( link, seq, sizeof(fd_txn_m_t), max_sz );
  fd_txn_m_t const * txnm = (fd_txn_m_t const *)fd_chunk_to_laddr_const( link->mem, meta->chunk );
  FD_TEST( txnm->txn_t_sz>0U );
  return txnm;
}

static void
bam_fuzz_ingest_result_link( bam_fuzz_state_t *      f,
                             ulong                   in_idx,
                             bam_fuzz_link_t const * link,
                             ulong                   seq ) {
  fd_frag_meta_t const * meta = bam_fuzz_link_frag( link, seq, sizeof(fd_bam_bundle_result_t), sizeof(fd_bam_bundle_result_t) );
  fd_bam_bundle_result_t const * result =
      (fd_bam_bundle_result_t const *)fd_chunk_to_laddr_const( link->mem, meta->chunk );

  if( FD_UNLIKELY( result->execution_success ) ) {
    bam_fuzz_sent_set_t const * sent = bam_fuzz_sent_set_query_const( f->sent_set, (ulong)result->seq_id+1UL, NULL );
    FD_TEST( sent && sent->clean );
  }

  fd_bam_tile_t * state = f->state;
  ushort depth_before = state->feedback_queue_depth;
  ushort tail_before  = state->bam_results_tail;
  ulong drops_before  = state->metrics.feedback_results_dropped_cnt;
  fd_bam_test_receive_ingress_frag( state, in_idx, meta->sig, meta->chunk, meta->sz );

  if( FD_UNLIKELY( state->feedback_queue_depth==depth_before &&
                   state->metrics.feedback_results_dropped_cnt==drops_before ) ) {
    FD_TEST( state->bam_results_tail==tail_before );
    bam_fuzz_assert_shadow_queue( f );
    return;
  }
  bam_fuzz_check_enqueue( f, depth_before, tail_before, drops_before, result );
}

static void
bam_fuzz_reset_preserving_feedback( bam_fuzz_state_t * f ) {
  bam_fuzz_assert_shadow_queue( f );

  fd_bam_client_reset( f->state );

  bam_fuzz_assert_shadow_queue( f );
}

static fd_txn_m_t const *
bam_fuzz_assert_bam_publish( bam_fuzz_state_t const * f,
                             fd_frag_meta_t const *   meta ) {
  fd_txn_m_t const * txnm = (fd_txn_m_t const *)fd_chunk_to_laddr_const( f->bam_out.mem, meta->chunk );
  FD_TEST( txnm->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  FD_TEST( txnm->payload_sz>0U );
  FD_TEST( txnm->payload_sz<=FD_TXN_MTU );
  FD_TEST( txnm->bam.txn_cnt<=FD_BAM_MAX_TXN_PER_ATOMIC_BATCH );
  FD_TEST( txnm->bam.batch_idx<txnm->bam.txn_cnt );
  FD_TEST( txnm->bam.max_schedule_slot!=ULONG_MAX );

  if( txnm->bam.revert_on_error ) {
    FD_TEST( txnm->block_engine.bundle_id==((ulong)txnm->bam.seq_id + 1UL) );
    FD_TEST( txnm->block_engine.bundle_txn_cnt==
             (txnm->bam.batch_idx ? 0UL : (ulong)txnm->bam.txn_cnt) );
  } else {
    FD_TEST( txnm->block_engine.bundle_id==0UL );
    FD_TEST( txnm->block_engine.bundle_txn_cnt==0UL );
  }

  /* A poisoned member may not parse, and BAM forwards it unparsed */
  uchar txn_buf[ FD_TXN_MAX_SZ ];
  FD_TEST( ( !fd_txn_parse( fd_txn_m_payload_const( txnm ), txnm->payload_sz, txn_buf, NULL ) )==( !txnm->txn_t_sz ) );
  return txnm;
}

static void
bam_fuzz_ingest_pack_outputs( bam_fuzz_state_t *     f,
                              bam_fuzz_res_t const * res ) {
  fd_bam_tile_t * state = f->state;

  bam_fuzz_range_t r = res->out[ BAM_FUZZ_PACK_OUT_BAM_LEADER ];
  for( ulong seq=r.lo; seq<r.hi; seq++ ) {
    bam_fuzz_link_t const * link = &f->pack_out[ BAM_FUZZ_PACK_OUT_BAM_LEADER ];
    fd_frag_meta_t const * meta = bam_fuzz_link_frag( link, seq, sizeof(fd_bam_leader_state_t), sizeof(fd_bam_leader_state_t) );
    fd_bam_leader_state_t const * leader = (fd_bam_leader_state_t const *)fd_chunk_to_laddr_const( link->mem, meta->chunk );
    FD_TEST( leader->slot!=ULONG_MAX );
    fd_bam_test_receive_ingress_frag( state, state->pack_bam_leader_in_idx, meta->sig, meta->chunk, meta->sz );
    FD_TEST( state->bam_leader_state.slot==leader->slot );
    FD_TEST( state->bam_leader_state.tick==leader->tick );
    FD_TEST( state->bam_leader_state.slot_cu_budget_remaining==leader->slot_cu_budget_remaining );
    FD_TEST( state->bam_leader_state.current_slot_has_bam_work==leader->current_slot_has_bam_work );
    fd_grpc_client_t * client = state->grpc_client;
    if( FD_UNLIKELY( client &&
                     ( !fd_h2_rbuf_is_empty( client->frame_tx ) ||
                       ( client->request_stream && client->request_tx_op->chunk_sz ) ) ) ) {
      test_bam_expect_leader_state( state, leader->slot, leader->tick, fd_bam_slot_tail_remaining_us( leader->slot_end_ns, fd_bam_now() ), leader->slot_cu_budget_remaining );
    }
  }

  r = res->out[ BAM_FUZZ_PACK_OUT_BAM_RESULT ];
  for( ulong seq=r.lo; seq<r.hi; seq++ ) {
    bam_fuzz_ingest_result_link( f, state->pack_bam_result_in_idx, &f->pack_out[ BAM_FUZZ_PACK_OUT_BAM_RESULT ], seq );
  }

  r = res->out[ BAM_FUZZ_PACK_OUT_EXECLE ];
  for( ulong seq=r.lo; seq<r.hi; seq++ ) {
    fd_frag_meta_t const * meta = bam_fuzz_link_frag( &f->pack_out[ BAM_FUZZ_PACK_OUT_EXECLE ], seq,
                                                      sizeof(fd_microblock_execle_trailer_t)+1UL, MAX_MICROBLOCK_SZ );
    ulong landed_cnt = bam_fuzz_execle_ib_landed_cnt( f->execle );
    bam_fuzz_res_t execle_res = bam_fuzz_execle_frag( f->execle, meta, seq );
    if( FD_UNLIKELY( bam_fuzz_execle_ib_landed_cnt( f->execle )!=landed_cnt ) ) bam_fuzz_pack_crank_landed( f->pack );
    bam_fuzz_range_t motor = execle_res.out[ BAM_FUZZ_EXECLE_OUT_MOTOR ];
    bam_fuzz_range_t results = execle_res.out[ BAM_FUZZ_EXECLE_OUT_MOTOR_BAM ];
    f->execle_output_cnt += motor.hi-motor.lo;
    for( ulong result_seq=results.lo; result_seq<results.hi; result_seq++ ) {
      bam_fuzz_ingest_result_link( f, state->motor_bam_in_idx, &f->execle_out[ BAM_FUZZ_EXECLE_OUT_MOTOR_BAM ], result_seq );
    }

    if( FD_UNLIKELY( f->pack_cfg->use_consumed_cus ) ) {
      bam_fuzz_range_t rebates = bam_fuzz_execle_credit( f->execle ).out[ BAM_FUZZ_EXECLE_OUT_PACK ];
      for( ulong rebate_seq=rebates.lo; rebate_seq<rebates.hi; rebate_seq++ ) {
        fd_frag_meta_t const * rebate = bam_fuzz_link_frag( &f->execle_out[ BAM_FUZZ_EXECLE_OUT_PACK ], rebate_seq,
                                                            FD_PACK_REBATE_MIN_SZ, FD_PACK_REBATE_MAX_SZ );
        bam_fuzz_res_t pack_res = bam_fuzz_pack_rebate_frag( f->pack, rebate, rebate_seq, g_bam_fuzz_now );
        bam_fuzz_ingest_pack_outputs( f, &pack_res );
      }
    }
  }
}

static void
bam_fuzz_pump_pack( bam_fuzz_state_t * f,
                    ulong              max_iter ) {
  for( ulong i=0UL; i<max_iter; i++ ) {
    bam_fuzz_res_t res = bam_fuzz_pack_credit( f->pack, g_bam_fuzz_now );
    bam_fuzz_ingest_pack_outputs( f, &res );
    int idle = 1;
    for( ulong j=0UL; j<BAM_FUZZ_OUT_MAX; j++ ) idle &= res.out[ j ].lo==res.out[ j ].hi;
    if( FD_UNLIKELY( idle ) ) break;
  }
}

static void
bam_fuzz_sync_pack_leader( bam_fuzz_state_t * f ) {
  ulong slot = f->leader_state.slot;
  fd_banks_t * banks;
  fd_accdb_t * accdb;
  void const * bank;
  ulong        bank_idx;
  bam_fuzz_execle_prepare_slot( f->execle, slot, &banks, &accdb, &bank, &bank_idx );
  bam_fuzz_resolv_prepare_slot( f->resolv, slot, banks, accdb, (fd_bank_t *)bank );
  bam_fuzz_res_t res = bam_fuzz_pack_set_leader_slot( f->pack, &f->leader_state, bank, bank_idx, slot==f->optimistic_slot, g_bam_fuzz_now );
  bam_fuzz_ingest_pack_outputs( f, &res );
  bam_fuzz_pump_pack( f, 4UL );
}

/* bam_fuzz_set_leader makes the current slot a leader slot ending
   slot_ns from now, with a CU limit of cu_limit, that pack enters tick
   ticks after it began. */

static void
bam_fuzz_set_leader( bam_fuzz_state_t * f,
                     long               slot_ns,
                     uint               cu_limit,
                     ushort             tick ) {
  f->leader_state = (fd_bam_leader_state_t) {
    .slot                     = f->current_slot,
    .slot_end_ns              = g_bam_fuzz_now + slot_ns,
    .slot_cu_budget_remaining = cu_limit,
    .tick                     = tick,
  };
  bam_fuzz_sync_pack_leader( f );
}

/* bam_fuzz_resolve_parent resolves the leader slot's unconfirmed parent,
   if it has one, as how says (BAM_FUZZ_PARENT_*). */

static void
bam_fuzz_resolve_parent( bam_fuzz_state_t * f,
                         int                how,
                         int                late ) {
  if( FD_UNLIKELY( !bam_fuzz_pack_parent_unconfirmed( f->pack ) ) ) return;
  f->optimistic_slot = 0UL;

  void const * bank     = NULL;
  ulong        bank_idx = ULONG_MAX;
  if( FD_UNLIKELY( how==BAM_FUZZ_PARENT_SWITCH ) ) {
    bam_fuzz_execle_switch_bank( f->execle, &bank, &bank_idx );
    f->leader_state.slot_end_ns = g_bam_fuzz_now + 1000000L;
  }
  bam_fuzz_res_t res = bam_fuzz_pack_resolve_parent( f->pack, how, late, &f->leader_state, bank, bank_idx, g_bam_fuzz_now );
  bam_fuzz_ingest_pack_outputs( f, &res );

  int goes_on = how==BAM_FUZZ_PARENT_SWITCH || ( how==BAM_FUZZ_PARENT_CONFIRM && !late );
  if( FD_UNLIKELY( !goes_on ) ) {
    f->leader_state = (fd_bam_leader_state_t){ .slot = ULONG_MAX };
    bam_fuzz_sync_pack_leader( f );
  }
  bam_fuzz_pump_pack( f, 8UL );
}

static void
bam_fuzz_assert_txnm_preserved( fd_txn_m_t const * txnm,
                                fd_txn_m_t const * bam_txnm ) {
  FD_TEST( txnm->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  FD_TEST( txnm->payload_sz==bam_txnm->payload_sz );
  FD_TEST( 0==memcmp( fd_txn_m_payload_const( txnm ),
                      fd_txn_m_payload_const( bam_txnm ),
                      bam_txnm->payload_sz ) );
  FD_TEST( txnm->bam.seq_id==bam_txnm->bam.seq_id );
  FD_TEST( txnm->bam.txn_cnt==bam_txnm->bam.txn_cnt );
  FD_TEST( txnm->bam.batch_idx==bam_txnm->bam.batch_idx );
  FD_TEST( txnm->bam.max_schedule_slot==bam_txnm->bam.max_schedule_slot );
  FD_TEST( txnm->bam.revert_on_error==bam_txnm->bam.revert_on_error );
}

static void
bam_fuzz_pump_resolv( bam_fuzz_state_t * f,
                      ulong              max_iter ) {
  for( ulong i=0UL; i<max_iter; i++ ) {
    bam_fuzz_range_t r = bam_fuzz_resolv_credit( f->resolv ).out[ 0 ];
    for( ulong pack_seq=r.lo; pack_seq<r.hi; pack_seq++ ) {
      fd_frag_meta_t const * pack_meta = bam_fuzz_link_frag( &f->resolv_out[ 0 ], pack_seq, sizeof(fd_txn_m_t), FD_TPU_RESOLVED_MTU );
      bam_fuzz_res_t pack_res = bam_fuzz_pack_frag( f->pack, pack_meta, pack_seq, g_bam_fuzz_now );
      bam_fuzz_ingest_pack_outputs( f, &pack_res );
    }
    if( FD_UNLIKELY( r.hi==r.lo ) ) break;
  }
}

/* bam_fuzz_pump_dedup offers dedup the frag at the head of each verify
   output, last verify tile first, until it takes none: like a stem
   whose round robin reaches later BAM frags before the one dedup waits
   on.  Each frag dedup takes runs on through resolv and pack.  Returns
   the number of frags dedup took. */

static ulong
bam_fuzz_pump_dedup( bam_fuzz_state_t * f ) {
  ulong took = 0UL;
  for( int progress=1; progress; ) {
    progress = 0;
    for( ulong i=BAM_FUZZ_VERIFY_CNT; i; i-- ) {
      ulong v = i-1UL;
      if( f->verify_took[ v ]==f->verify_pub[ v ] ) continue;
      ulong verify_seq = f->verify_took[ v ];
      fd_frag_meta_t const * verify_meta = bam_fuzz_link_frag( &f->verify_out[ v ][ 0 ], verify_seq, sizeof(fd_txn_m_t), FD_TPU_PARSED_MTU );
      int held;
      bam_fuzz_range_t dr = bam_fuzz_dedup_frag( f->dedup, v, verify_meta, verify_seq, &held ).out[ 0 ];
      if( held ) continue;
      FD_TEST( verify_meta->sig==++f->dedup_took ); /* bam_verif order */
      f->verify_took[ v ]++;
      took++;
      progress = 1;

      /* Checked as BAM published it, maybe unparsed */
      fd_frag_meta_t const * bam_meta = bam_fuzz_link_frag( &f->bam_out, verify_meta->sig-1UL, sizeof(fd_txn_m_t), FD_TPU_PARSED_MTU );
      fd_txn_m_t const * bam_txnm = (fd_txn_m_t const *)fd_chunk_to_laddr_const( f->bam_out.mem, bam_meta->chunk );
      for( ulong dedup_seq=dr.lo; dedup_seq<dr.hi; dedup_seq++ ) {
        fd_frag_meta_t const * dedup_meta;
        fd_txn_m_t const * dedup_txnm = bam_fuzz_link_txnm( &f->dedup_out[ 0 ], dedup_seq, FD_TPU_PARSED_MTU, &dedup_meta );
        bam_fuzz_assert_txnm_preserved( dedup_txnm, bam_txnm );
        FD_TEST( dedup_meta->sig==1UL );

        bam_fuzz_range_t rr = bam_fuzz_resolv_frag( f->resolv, dedup_meta, dedup_seq ).out[ 0 ];
        for( ulong pack_seq=rr.lo; pack_seq<rr.hi; pack_seq++ ) {
          fd_frag_meta_t const * pack_meta;
          fd_txn_m_t const * pack_txnm = bam_fuzz_link_txnm( &f->resolv_out[ 0 ], pack_seq, FD_TPU_RESOLVED_MTU, &pack_meta );
          bam_fuzz_assert_txnm_preserved( pack_txnm, bam_txnm );

          bam_fuzz_res_t pack_res = bam_fuzz_pack_frag( f->pack, pack_meta, pack_seq, g_bam_fuzz_now );
          bam_fuzz_ingest_pack_outputs( f, &pack_res );
          bam_fuzz_pump_pack( f, 8UL );
        }
      }
    }
  }
  return took;
}

static void
bam_fuzz_run_pipeline( bam_fuzz_state_t *     f,
                       fd_frag_meta_t const * bam_meta,
                       fd_txn_m_t const *     bam_txnm,
                       ulong                  bam_seq ) {
  /* Every verify tile polls bam_verif and exactly one takes the frag */
  for( ulong v=0UL; v<BAM_FUZZ_VERIFY_CNT; v++ ) {
    bam_fuzz_range_t vr = bam_fuzz_verify_frag( f->verify[ v ], bam_meta, bam_seq ).out[ 0 ];
    FD_TEST( vr.hi-vr.lo==(ulong)( v==bam_seq%BAM_FUZZ_VERIFY_CNT ) );
    for( ulong verify_seq=vr.lo; verify_seq<vr.hi; verify_seq++ ) {
      fd_frag_meta_t const * verify_meta;
      fd_txn_m_t const * verify_txnm = bam_fuzz_link_txnm( &f->verify_out[ v ][ 0 ], verify_seq, FD_TPU_PARSED_MTU, &verify_meta );
      bam_fuzz_assert_txnm_preserved( verify_txnm, bam_txnm );
      FD_TEST( verify_meta->sig==bam_seq+1UL );
    }
    f->verify_pub[ v ] = vr.hi;
  }

  if( !( (bam_seq+1UL) % f->dedup_lag ) ) bam_fuzz_pump_dedup( f );
  bam_fuzz_pump_resolv( f, 4UL );
}

static void
bam_fuzz_drain_pending_txns( bam_fuzz_state_t * f,
                             ulong              max_credit ) {
  if( FD_UNLIKELY( !max_credit ) ) return;

  fd_bam_tile_t * state = f->state;
  ulong out_idx = state->verify_out.idx;
  ulong seq_before = f->env->stem_seqs[ out_idx ];

  if( FD_UNLIKELY( max_credit==ULONG_MAX ) ) {
    (void)test_bam_env_drain_all_pending_txns( f->env );
  } else {
    for( ulong i=0UL; i<max_credit && !bam_pending_txn_empty( state->pending_txns ); i++ ) {
      if( FD_UNLIKELY( !test_bam_env_drain_pending_txns( f->env ) ) ) break;
    }
  }

  ulong seq_after = f->env->stem_seqs[ out_idx ];
  FD_TEST( seq_after>=seq_before );
  for( ulong seq=seq_before; seq<seq_after; seq++ ) {
    fd_frag_meta_t const * meta = bam_fuzz_link_frag( &f->bam_out, seq, sizeof(fd_txn_m_t), FD_TPU_PARSED_MTU );
    bam_fuzz_run_pipeline( f, meta, bam_fuzz_assert_bam_publish( f, meta ), seq );
  }

  /* All of bam_verif is verified, so dedup takes every frag left */
  if( bam_fuzz_pump_dedup( f ) ) bam_fuzz_pump_resolv( f, 4UL );
  for( ulong v=0UL; v<BAM_FUZZ_VERIFY_CNT; v++ ) FD_TEST( f->verify_took[ v ]==f->verify_pub[ v ] );
  FD_TEST( f->dedup_took==seq_after );
}

static void
bam_fuzz_assert_invariants( bam_fuzz_state_t const * f ) {
  fd_bam_tile_t const * state = f->state;
  bam_fuzz_assert_shadow_queue( f );
  FD_TEST( bam_pending_txn_cnt( state->pending_txns ) <= bam_pending_txn_max( state->pending_txns ) );
  FD_TEST( state->verify_out.chunk >= state->verify_out.chunk0 );
  FD_TEST( state->verify_out.chunk <= state->verify_out.wmark );
}

static ulong
bam_fuzz_make_batch_specs( bam_fuzz_state_t *      f,
                           bam_fuzz_batch_spec_t * specs,
                           uchar                   a,
                           uchar                   b,
                           uchar                   c ) {
  ulong batch_cnt = (b & 0x80U)
                  ? (ulong)BAM_FUZZ_MAX_BATCHES
                  : 1UL + (ulong)( (a>>5) & 3U );
  batch_cnt = fd_ulong_min( batch_cnt, (ulong)BAM_FUZZ_MAX_BATCHES );

  for( ulong i=0UL; i<batch_cnt; i++ ) {
    _Bool revert_on_error = !!( (b >> (i & 3UL)) & 1U );
    uchar txn_cnt = revert_on_error
                  ? (uchar)( 1U + (uchar)(((uint)a + (uint)i) % FD_BAM_MAX_TXN_PER_ATOMIC_BATCH) )
                  : 1U;

    ulong max_schedule_slot;
    if( FD_UNLIKELY( b & 0x20U ) ) max_schedule_slot = f->current_slot ? f->current_slot-1UL : 0UL;
    else                           max_schedule_slot = f->current_slot + (ulong)((c >> 5) & 3U);

    specs[ i ] = (bam_fuzz_batch_spec_t) {
      .seq_id            = f->next_seq++,
      .max_schedule_slot = max_schedule_slot,
      .txn_cnt           = txn_cnt,
      .revert_on_error   = (uchar)revert_on_error,
    };
    for( uchar j=0U; j<txn_cnt; j++ ) {
      specs[ i ].payload_seed[ j ] = (uint)c + 17U*(uint)i + 5U*(uint)j;
    }
  }
  /* Reserved by 02_v1_4096_full_pipeline. */
  if( FD_UNLIKELY( a==4U && !b && c==128U ) ) specs[ 0 ].payload_seed[ 0 ] = UINT_MAX;

  return batch_cnt;
}

static void
bam_fuzz_remember_batch( bam_fuzz_state_t * f,
                         uchar              a,
                         uchar              b,
                         uchar              c ) {
  f->last_batch_cnt = bam_fuzz_make_batch_specs( f, f->last_batch, a, b, c );
  f->has_last_batch = 1U;
}

static void
bam_fuzz_deliver_specs( bam_fuzz_state_t *            f,
                        bam_fuzz_batch_spec_t const * specs,
                        ulong                         spec_cnt,
                        ulong                         drain_credit ) {
  fd_bam_tile_t * state = f->state;
  if( FD_UNLIKELY( !( state->bam_stream && state->bam_stream_live ) ) ) return;

  bam_fuzz_sync_pack_leader( f );

  fd_bam_pb_atomic_txn_batch_t batches[ BAM_FUZZ_MAX_BATCHES ];
  fd_bam_pb_packet_t           packets[ BAM_FUZZ_MAX_BATCHES ][ FD_BAM_MAX_TXN_PER_ATOMIC_BATCH ];

  FD_TEST( spec_cnt<=BAM_FUZZ_MAX_BATCHES );
  for( ulong i=0UL; i<spec_cnt; i++ ) {
    uchar txn_cnt = specs[ i ].txn_cnt;
    FD_TEST( txn_cnt<=FD_BAM_MAX_TXN_PER_ATOMIC_BATCH );
    int poisoned = 0;
    for( uchar j=0U; j<txn_cnt; j++ ) {
      fd_bam_pb_packet_t * pkt = &packets[ i ][ j ];
      _Bool v1 = specs[ i ].payload_seed[ j ]==UINT_MAX;
      ulong         payload_sz;
      uchar const * payload = bam_fuzz_fixture( v1 ? BAM_FUZZ_FIXTURE_CNT : specs[ i ].payload_seed[ j ] % BAM_FUZZ_FIXTURE_CNT, &payload_sz );
      if( FD_UNLIKELY( v1 ) ) FD_TEST( payload_sz==FD_TXN_MTU && payload[0]==(0x80U|FD_TXN_V1) );
      FD_TEST( payload_sz <= sizeof(pkt->data.bytes) );

      uchar txn_buf[ FD_TXN_MAX_SZ ];
      FD_TEST( fd_txn_parse( payload, payload_sz, txn_buf, NULL ) );

      *pkt = (fd_bam_pb_packet_t){0};
      pkt->data.size = (uint)payload_sz;
      fd_memcpy( pkt->data.bytes, payload, payload_sz );
      pkt->has_meta = 1U;
      pkt->meta.size = payload_sz;
      pkt->meta.has_flags = 1U;
      pkt->meta.flags.revert_on_error = specs[ i ].revert_on_error;

      uchar poison = specs[ i ].poison[ j ];
      FD_TEST( poison<BAM_FUZZ_POISON_CNT );
      switch( poison ) {
        case BAM_FUZZ_POISON_BAD_SIG:
          pkt->data.bytes[ ((fd_txn_t const *)txn_buf)->signature_off ] ^= (uchar)1;
          break;
        case BAM_FUZZ_POISON_VOTE:
          test_bam_init_simple_vote_packet( pkt, specs[ i ].revert_on_error );
          break;
        case BAM_FUZZ_POISON_JUNK:
          pkt->data.size = (uint)( payload_sz/2UL );
          pkt->meta.size = pkt->data.size;
          break;
        case BAM_FUZZ_POISON_ALUT:
          pkt->data.size = (uint)bam_fuzz_alut_txn_sz;
          pkt->meta.size = pkt->data.size;
          fd_memcpy( pkt->data.bytes, bam_fuzz_alut_txn, bam_fuzz_alut_txn_sz );
          FD_TEST( fd_txn_parse( pkt->data.bytes, pkt->data.size, txn_buf, NULL ) );
          FD_TEST( ((fd_txn_t const *)txn_buf)->addr_table_adtl_cnt );
          break;
        default: /* none, or dup below */
          break;
      }
      /* A member alone cannot repeat another */
      poisoned |= poison!=BAM_FUZZ_POISON_NONE && !( poison==BAM_FUZZ_POISON_DUP && txn_cnt==1U );
    }
    /* Once every member is built, so the copy is what BAM receives */
    int junk[ FD_BAM_MAX_TXN_PER_ATOMIC_BATCH ];
    for( uchar j=0U; j<txn_cnt; j++ ) junk[ j ] = specs[ i ].poison[ j ]==BAM_FUZZ_POISON_JUNK;
    for( uchar j=0U; j<txn_cnt; j++ ) {
      if( FD_LIKELY( specs[ i ].poison[ j ]!=BAM_FUZZ_POISON_DUP || txn_cnt==1U ) ) continue;
      uchar src = j ? (uchar)( j-1U ) : 1U;
      packets[ i ][ j ] = packets[ i ][ src ];
      junk   [ j ]      = junk   [ src ];
    }
    for( uchar j=0U; j<txn_cnt; j++ ) {
      uchar txn_buf[ FD_TXN_MAX_SZ ];
      FD_TEST( ( !fd_txn_parse( packets[ i ][ j ].data.bytes, packets[ i ][ j ].data.size, txn_buf, NULL ) )==junk[ j ] );
    }

    ulong key = (ulong)specs[ i ].seq_id + 1UL;
    bam_fuzz_sent_set_t * sent = bam_fuzz_sent_set_query( f->sent_set, key, NULL );
    if( FD_LIKELY( !sent ) ) {
      sent = bam_fuzz_sent_set_insert( f->sent_set, key );
      FD_TEST( sent );
      sent->clean = 0;
    }
    if( FD_LIKELY( !poisoned ) ) sent->clean = 1;

    batches[ i ] = (fd_bam_pb_atomic_txn_batch_t){0};
    batches[ i ].seq_id            = specs[ i ].seq_id;
    batches[ i ].max_schedule_slot = specs[ i ].max_schedule_slot;
    batches[ i ].packets           = packets[ i ];
    batches[ i ].packets_count     = specs[ i ].txn_cnt;
  }

  uchar pb[ BAM_FUZZ_PB_BUF_SZ ];
  size_t pb_sz = test_bam_encode_scheduler_multi_batch_response( batches, spec_cnt, pb, sizeof(pb) );
  ushort depth_before = state->feedback_queue_depth;
  ushort tail_before  = state->bam_results_tail;
  ulong drops_before  = state->metrics.feedback_results_dropped_cnt;
  fd_bam_client_grpc_callbacks.rx_msg( state, pb, pb_sz, FD_BAM_CLIENT_REQ_BAM_InitSchedulerStream );
  FD_TEST( state->metrics.feedback_results_dropped_cnt>=drops_before );
  if( FD_UNLIKELY( state->metrics.feedback_results_dropped_cnt>drops_before ) ) {
    f->observed_result_drop = 1U;
  }
  bam_fuzz_mirror_queue_growth( f, depth_before, tail_before );
  /* A stale replay does not necessarily append an OUTSIDE_SLOT result: the
     durable result FIFO deliberately suppresses a second terminal result with
     the same (generation, slot, seq_id) identity.  Do not infer an expected
     result solely from max_schedule_slot here.  The explicit checkpoint in
     bam_fuzz_require_outside_slot_path drains the FIFO, uses a fresh seq_id,
     and validates the production OUTSIDE_SLOT path without that ambiguity. */
  bam_fuzz_drain_pending_txns( f, drain_credit );
}

/* Validates results[ idx ] of a (possibly batched) outbound result message
   against the expected shadow-queue entry. */

static void
bam_fuzz_assert_decoded_result_at( fd_bam_bundle_result_t const *     expected,
                                   test_bam_decoded_message_t const * decoded,
                                   ulong                              idx ) {
  fd_bam_pb_atomic_txn_batch_result_t const * result = &decoded->multi.results[ idx ];
  FD_TEST( result->seq_id==expected->seq_id );
  if( expected->execution_success ) {
    FD_TEST( result->which_result==FD_BAM_PB_ATOMIC_TXN_BATCH_RESULT_COMMITTED_TAG );
    test_bam_committed_results_t const * committed = &decoded->multi.committed[ idx ];
    FD_TEST( committed->txn_cnt==expected->bundle_txn_cnt );
    for( uchar i=0U; i<expected->bundle_txn_cnt; i++ ) {
      fd_bam_pb_transaction_committed_result_t const * txn = &committed->txns[ i ];
      FD_TEST( txn->execution_success==( expected->sanitize_success[ i ] && !expected->transaction_err[ i ] ) );
      FD_TEST( txn->cus_consumed==expected->consumed_cus[ i ] );
      FD_TEST( txn->feepayer_balance_lamports==expected->feepayer_balance_lamports[ i ] );
      FD_TEST( txn->loaded_accounts_data_size==expected->loaded_accounts_data_size[ i ] );
    }
  } else {
    FD_TEST( result->which_result==FD_BAM_PB_ATOMIC_TXN_BATCH_RESULT_NOT_COMMITTED_TAG );
    fd_bam_pb_not_committed_t const * not_committed = &result->result.not_committed;
    FD_TEST( not_committed->which_reason!=0U );

    switch( expected->bundle_err ) {
    case FD_BAM_BUNDLE_ERR_NONE:
      break;
    case FD_BAM_BUNDLE_ERR_DESER:
      FD_TEST( not_committed->which_reason==FD_BAM_PB_NOT_COMMITTED_DESERIALIZATION_ERROR_TAG );
      FD_TEST( not_committed->reason.deserialization_error.index==expected->deser_index );
      FD_TEST( not_committed->reason.deserialization_error.reason==
               (fd_bam_pb_deserialization_error_reason_t)expected->deser_reason );
      return;
    }

    if( FD_UNLIKELY( expected->scheduling_error!=FD_BAM_SCHED_ERR_NONE ) ) {
      FD_TEST( not_committed->which_reason==FD_BAM_PB_NOT_COMMITTED_SCHEDULING_ERROR_TAG );
      FD_TEST( not_committed->reason.scheduling_error==
               (fd_bam_pb_scheduling_error_t)expected->scheduling_error );
      return;
    }

    for( uchar i=0U; i<expected->bundle_txn_cnt; i++ ) {
      if( FD_UNLIKELY( !expected->sanitize_success[ i ] ) ) {
        FD_TEST( not_committed->which_reason==FD_BAM_PB_NOT_COMMITTED_DESERIALIZATION_ERROR_TAG );
        FD_TEST( not_committed->reason.deserialization_error.index==i );
        FD_TEST( not_committed->reason.deserialization_error.reason==
                 FD_BAM_PB_DESERIALIZATION_ERROR_REASON_SANITIZE_ERROR );
        return;
      }
    }

    if( FD_UNLIKELY( !expected->transaction_err_count ) ) {
      FD_TEST( not_committed->which_reason==FD_BAM_PB_NOT_COMMITTED_GENERIC_INVALID_TAG );
      FD_TEST( !strcmp( not_committed->reason.generic_invalid.message,
                        FD_BAM_ERR_MSG_BUNDLE_EXECUTION_FAILED ) );
      return;
    }

    uchar err_idx = 0U;
    _Bool found_non_cancelled = 0;
    for( uchar i=0U; i<expected->bundle_txn_cnt; i++ ) {
      if( FD_LIKELY( expected->transaction_err[ i ]!=FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED ) ) {
        err_idx = i;
        found_non_cancelled = 1;
        break;
      }
    }

    if( FD_UNLIKELY( !found_non_cancelled && expected->bundle_txn_cnt>1U ) ) {
      FD_TEST( not_committed->which_reason==FD_BAM_PB_NOT_COMMITTED_SCHEDULING_ERROR_TAG );
      FD_TEST( not_committed->reason.scheduling_error==FD_BAM_PB_SCHEDULING_ERROR_POH_TIMEOUT );
    } else {
      FD_TEST( not_committed->which_reason==FD_BAM_PB_NOT_COMMITTED_TRANSACTION_ERROR_TAG );
      FD_TEST( not_committed->reason.transaction_error.index==err_idx );
      FD_TEST( not_committed->reason.transaction_error.reason==
               (fd_bam_pb_transaction_error_reason_t)expected->transaction_err[ err_idx ] );
    }
  }
}

static void
bam_fuzz_drain_leader_state( bam_fuzz_state_t * f ) {
  fd_bam_tile_t * state = f->state;
  if( FD_LIKELY( !state->bam_leader_pending ) ) return;

  bam_fuzz_ensure_scheduler_stream( f );
  int sent = fd_bam_send_leader_state( state, &state->bam_leader_state );
  if( FD_UNLIKELY( !sent ) ) {
    FD_TEST( !state->bam_leader_pending );
    return;
  }

  state->bam_leader_pending = 0U;
  fd_bam_leader_state_t const * ls = &state->bam_leader_state;
  test_bam_expect_leader_state( state, ls->slot, ls->tick, fd_bam_slot_tail_remaining_us( ls->slot_end_ns, fd_bam_now() ), ls->slot_cu_budget_remaining );
}

static void
bam_fuzz_drain_result_queue( bam_fuzz_state_t * f,
                             ulong              max_cnt ) {
  fd_bam_tile_t * state = f->state;
  bam_fuzz_ensure_scheduler_stream( f );
  bam_fuzz_drain_leader_state( f );

  bam_fuzz_assert_shadow_queue( f );
  for( ulong i=0UL; i<max_cnt && state->feedback_queue_depth; i++ ) {
    ushort pending     = state->feedback_queue_depth;
    ushort head_before = state->bam_results_head;

    /* One flush drains up to FD_BAM_RESULTS_PER_MESSAGE queued results into a
       single repeated-result message, so snapshot the whole expected batch
       before flushing. */
    uint expected_cnt = fd_uint_min( (uint)pending, FD_BAM_RESULTS_PER_MESSAGE );
    fd_bam_bundle_result_t expected[ FD_BAM_RESULTS_PER_MESSAGE ];
    for( uint k=0U; k<expected_cnt; k++ ) {
      expected[ k ] = f->durable_results[ ( f->durable_results_head + k ) % FD_BAM_MAX_PENDING_RESULTS ];
    }

    int flush_busy = fd_bam_flush_results( state );
    if( FD_UNLIKELY( !flush_busy ) ) {
      bam_fuzz_assert_shadow_queue( f );
      return;
    }

    test_bam_decoded_message_t decoded;
    test_bam_expect_msg( state, &decoded, FD_BAM_PB_SCHEDULER_MESSAGE_V0_MULTIPLE_ATOMIC_TXN_BATCH_RESULT_TAG );
    FD_TEST( decoded.multi.result_cnt==(ulong)expected_cnt );
    for( uint k=0U; k<expected_cnt; k++ ) bam_fuzz_assert_decoded_result_at( &expected[ k ], &decoded, k );

    FD_TEST( state->feedback_queue_depth==(ushort)( (uint)pending-expected_cnt ) );
    FD_TEST( state->bam_results_head==(ushort)(( (uint)head_before+expected_cnt ) % FD_BAM_MAX_PENDING_RESULTS) );
    bam_fuzz_shadow_pop_results( f, expected_cnt );
    bam_fuzz_assert_shadow_queue( f );
  }
}

static void
bam_fuzz_enqueue_synthetic_result( bam_fuzz_state_t * f,
                                   uchar              b,
                                   uchar              c ) {
  fd_bam_tile_t * state = f->state;
  ushort depth_before = state->feedback_queue_depth;
  ushort tail_before  = state->bam_results_tail;
  ulong drops_before  = state->metrics.feedback_results_dropped_cnt;

  uchar txn_cnt = (uchar)( 1U + (uchar)( c % FD_BAM_MAX_TXN_PER_ATOMIC_BATCH ) );
  fd_bam_bundle_result_t res = test_make_bundle_result( f->next_seq++, f->current_slot + (ulong)( b & 7U ), txn_cnt );
  res.scheduler_gen = state->scheduler_gen;
  fd_bam_enqueue_result( state, &res );
  bam_fuzz_check_enqueue( f, depth_before, tail_before, drops_before, &res );
}

static void
bam_fuzz_force_result_drop( bam_fuzz_state_t * f,
                            uchar              b,
                            uchar              c ) {
  bam_fuzz_ensure_scheduler_stream( f );

  fd_bam_tile_t * state = f->state;
  ulong forced_cnt = FD_BAM_MAX_PENDING_RESULTS - (ulong)state->feedback_queue_depth + 1UL;
  if( FD_UNLIKELY( f->forced_result_cnt+forced_cnt>BAM_FUZZ_FORCED_RESULT_MAX ) ) return;
  f->forced_result_cnt += forced_cnt;

  while( state->feedback_queue_depth<FD_BAM_MAX_PENDING_RESULTS ) {
    bam_fuzz_enqueue_synthetic_result( f, b, c );
  }

  ulong drops_before = state->metrics.feedback_results_dropped_cnt;
  bam_fuzz_enqueue_synthetic_result( f, b, c );
  FD_TEST( state->metrics.feedback_results_dropped_cnt==drops_before+1UL );
  FD_TEST( state->feedback_queue_depth==FD_BAM_MAX_PENDING_RESULTS );
  FD_TEST( f->observed_result_drop );
  bam_fuzz_assert_shadow_queue( f );
}

static void
bam_fuzz_require_outside_slot_path( bam_fuzz_state_t * f,
                                    uchar              c ) {
  bam_fuzz_ensure_scheduler_stream( f );
  bam_fuzz_drain_pending_txns( f, ULONG_MAX );
  bam_fuzz_drain_result_queue( f, ULONG_MAX );
  bam_fuzz_set_leader( f, 1000000L, BAM_FUZZ_SLOT_CU_LIMIT, (ushort)c );

  f->observed_outside_slot = 0U;
  bam_fuzz_batch_spec_t spec = {
    .seq_id            = f->next_seq++,
    .max_schedule_slot = f->current_slot ? f->current_slot-1UL : 0UL,
    .txn_cnt           = 1U,
    .revert_on_error   = 0U,
  };
  spec.payload_seed[ 0 ] = (uint)c;
  bam_fuzz_deliver_specs( f, &spec, 1UL, 0UL );
  FD_TEST( f->observed_outside_slot );
}

static void
bam_fuzz_require_txn_error_path( bam_fuzz_state_t * f,
                                 uchar              c ) {
  bam_fuzz_ensure_scheduler_stream( f );
  bam_fuzz_drain_pending_txns( f, ULONG_MAX );
  bam_fuzz_drain_result_queue( f, ULONG_MAX );
  if( FD_UNLIKELY( f->state->feedback_queue_depth ) ) {
    /* A prior event may have left the mock sender busy.  The durable FIFO
       survives a stream reset; drain it before creating checkpoint work. */
    bam_fuzz_reset_preserving_feedback( f );
    bam_fuzz_ensure_scheduler_stream( f );
    bam_fuzz_drain_result_queue( f, ULONG_MAX );
  }
  FD_TEST( !f->state->feedback_queue_depth );

  /* A prior checkpoint may have closed the current slot, and other input
     events can leave work targeted up to three slots ahead.  Move past
     both before requiring a fresh execution result. */
  f->current_slot += 4UL;
  g_bam_fuzz_now += (long)4000000L;
  bam_fuzz_set_leader( f, 1000000L, BAM_FUZZ_SLOT_CU_LIMIT, (ushort)c );
  FD_TEST( f->state->bam_leader_state.slot==f->current_slot );

  f->observed_txn_error = 0U;
  bam_fuzz_batch_spec_t specs[ BAM_FUZZ_MAX_BATCHES ];
  ulong spec_cnt = bam_fuzz_make_batch_specs( f, specs, 0x42U, 0x43U, c );
  f->txn_error_checkpoint_first_seq = specs[ 0 ].seq_id;
  f->txn_error_checkpoint_slot = f->current_slot;
  f->txn_error_checkpoint_gen = f->state->scheduler_gen;
  f->txn_error_checkpoint_cnt = (uchar)spec_cnt;
  /* Keep this coverage path in the active slot so Pack dispatches the
     transaction-error fixture during this pump. */
  for( ulong i=0UL; i<spec_cnt; i++ ) specs[ i ].max_schedule_slot = f->current_slot;
  bam_fuzz_deliver_specs( f, specs, spec_cnt, ULONG_MAX );
  bam_fuzz_drain_pending_txns( f, ULONG_MAX );
  bam_fuzz_pump_pack( f, 16UL );

  FD_TEST( f->observed_txn_error );
  f->txn_error_checkpoint_cnt = 0U;
}

static void
bam_fuzz_deliver_result_burst( bam_fuzz_state_t * f,
                               uchar              a,
                               uchar              b,
                               uchar              c ) {
  fd_bam_tile_t * state = f->state;
  if( FD_UNLIKELY( a & 0x80U ) ) {
    bam_fuzz_force_result_drop( f, b, c );
  } else {
    if( FD_LIKELY( !( a & 0x20U ) && f->leader_state.slot==ULONG_MAX ) ) {
      bam_fuzz_set_leader( f, 1000000L, BAM_FUZZ_SLOT_CU_LIMIT, (ushort)c );
    }

    bam_fuzz_ensure_scheduler_stream( f );
    ulong burst_cnt = 1UL + (ulong)( a & 7U );
    for( ulong i=0UL; i<burst_cnt && state->feedback_queue_depth<FD_BAM_MAX_PENDING_RESULTS; i++ ) {
      uchar variant = (uchar)( b + (uchar)i );
      _Bool stale = !!( variant & 2U );
      _Bool revert_on_error = !!( variant & 1U );
      uchar txn_cnt = revert_on_error
                    ? (uchar)( 1U + (uchar)(( (uint)c + (uint)i ) % FD_BAM_MAX_TXN_PER_ATOMIC_BATCH) )
                    : 1U;

      bam_fuzz_batch_spec_t spec = {
        .seq_id            = f->next_seq++,
        .max_schedule_slot = stale && f->current_slot ? f->current_slot-1UL : f->current_slot + (ulong)((c>>5) & 3U),
        .txn_cnt           = txn_cnt,
        .revert_on_error   = (uchar)revert_on_error,
      };
      for( uchar j=0U; j<txn_cnt; j++ ) spec.payload_seed[ j ] = (uint)c + 31U*(uint)i + 7U*(uint)j;
      ulong drain_credit = ( variant & 0x40U ) ? 0UL : 1UL;
      bam_fuzz_deliver_specs( f, &spec, 1UL, drain_credit );
    }
  }

  if( FD_UNLIKELY( a & 0x40U ) ) {
    bam_fuzz_reset_preserving_feedback( f );
    bam_fuzz_ensure_scheduler_stream( f );
  }
}

static void
bam_fuzz_apply_event( bam_fuzz_state_t * f,
                      bam_evt_kind_t     kind,
                      uchar              a,
                      uchar              b,
                      uchar              c ) {
  switch( kind ) {
    case BAM_EVT_SEND_BATCH:
      bam_fuzz_ensure_scheduler_stream( f );
      bam_fuzz_remember_batch( f, a, b, c );
      bam_fuzz_deliver_specs( f, f->last_batch, f->last_batch_cnt, ( b & 0x40U ) ? 0UL : 1UL + (ulong)( c & 3U ) );
      break;
    case BAM_EVT_REPLAY:
      if( FD_UNLIKELY( !f->has_last_batch ) ) bam_fuzz_remember_batch( f, a, b, c );
      bam_fuzz_ensure_scheduler_stream( f );
      bam_fuzz_deliver_specs( f, f->last_batch, f->last_batch_cnt, ( a & 0x40U ) ? 0UL : 1UL );
      break;
    case BAM_EVT_DUP_SEQ: {
      bam_fuzz_ensure_scheduler_stream( f );
      if( FD_UNLIKELY( !f->has_last_batch ) ) bam_fuzz_remember_batch( f, a, b, c );

      bam_fuzz_batch_spec_t dup = f->last_batch[ 0 ];
      dup.max_schedule_slot = (b & 0x20U) && f->current_slot ? f->current_slot-1UL : f->current_slot;
      dup.revert_on_error   = (uchar)!!( a & 1U );
      dup.txn_cnt           = dup.revert_on_error
                            ? (uchar)( 1U + (uchar)((b>>1) % FD_BAM_MAX_TXN_PER_ATOMIC_BATCH) )
                            : 1U;
      if( FD_UNLIKELY( c & 0x80U ) ) {
        dup.revert_on_error = 1U;
        dup.txn_cnt = (uchar)( 2U + (uchar)((b>>1) % (FD_BAM_MAX_TXN_PER_ATOMIC_BATCH-1U)) );
      }
      for( uchar i=0U; i<dup.txn_cnt; i++ ) dup.payload_seed[ i ] = (uint)c + 5U*(uint)i;
      bam_fuzz_deliver_specs( f, &dup, 1UL, ( c & 0x80U ) ? 1UL : ( ( a & 0x40U ) ? 0UL : 1UL ) );
      if( FD_UNLIKELY( c & 0x80U ) ) {
        f->last_batch[ 0 ] = dup;
        f->last_batch[ 0 ].seq_id = f->next_seq++;
        for( uchar i=0U; i<dup.txn_cnt; i++ ) f->last_batch[ 0 ].payload_seed[ i ] += 11U;
        f->last_batch_cnt = 1UL;
        f->has_last_batch = 1U;
        bam_fuzz_deliver_specs( f, f->last_batch, 1UL, ( a & 0x40U ) ? 0UL : 1UL );
      }
      break;
    }
    case BAM_EVT_NEW_SEQ_SAME_PAYLOAD:
      bam_fuzz_ensure_scheduler_stream( f );
      if( FD_UNLIKELY( !f->has_last_batch ) ) bam_fuzz_remember_batch( f, a, b, c );
      for( ulong i=0UL; i<f->last_batch_cnt; i++ ) {
        f->last_batch[ i ].seq_id = f->next_seq++;
        if( FD_UNLIKELY( a & 0x80U ) ) f->last_batch[ i ].max_schedule_slot = f->current_slot;
      }
      bam_fuzz_deliver_specs( f, f->last_batch, f->last_batch_cnt, ( b & 0x40U ) ? 0UL : 1UL );
      break;
    case BAM_EVT_ADVANCE_SLOT:
    case BAM_EVT_OPTIMISTIC_SLOT: {
      ulong delta = 1UL + (ulong)( a & 3U );
      f->current_slot += delta;
      g_bam_fuzz_now += (long)( delta * 1000000UL );
      if( FD_UNLIKELY( kind==BAM_EVT_OPTIMISTIC_SLOT ) ) f->optimistic_slot = f->current_slot;
      if( FD_LIKELY( kind==BAM_EVT_OPTIMISTIC_SLOT || !( b & 0x80U ) ) ) {
        bam_fuzz_set_leader( f, 1000000L, BAM_FUZZ_SLOT_CU_LIMIT + (uint)c*BAM_FUZZ_SLOT_CU_LIMIT_STEP, (ushort)( a + b ) );
      } else {
        f->leader_state = (fd_bam_leader_state_t){ .slot = ULONG_MAX };
        bam_fuzz_sync_pack_leader( f );
      }
      break;
    }
    case BAM_EVT_LEADER_OFF:
      f->leader_state = (fd_bam_leader_state_t){ .slot = ULONG_MAX };
      bam_fuzz_sync_pack_leader( f );
      break;
    case BAM_EVT_LEADER_ON:
      bam_fuzz_set_leader( f, (long)( 1000000UL + (ulong)a*1000UL ), BAM_FUZZ_SLOT_CU_LIMIT, (ushort)b );
      break;
    case BAM_EVT_RESOLVE_PARENT:
      bam_fuzz_resolve_parent( f, a & 3, b & 1 );
      break;
    case BAM_EVT_DISCONNECT:
      bam_fuzz_reset_preserving_feedback( f );
      break;
    case BAM_EVT_RECONNECT:
      bam_fuzz_ensure_scheduler_stream( f );
      break;
    case BAM_EVT_RESULT_BURST:
      bam_fuzz_deliver_result_burst( f, a, b, c );
      break;
    case BAM_EVT_PACK_CONFIG: /* applied before the first event */
      break;
    case BAM_EVT_POISON_MEMBER: {
      if( FD_UNLIKELY( a>=BAM_FUZZ_POISON_CNT ) ) break;
      bam_fuzz_ensure_scheduler_stream( f );
      if( FD_UNLIKELY( !f->has_last_batch ) ) bam_fuzz_remember_batch( f, a, b, c );
      bam_fuzz_batch_spec_t * spec = &f->last_batch[ c % f->last_batch_cnt ];
      spec->poison[ b % spec->txn_cnt ] = a;
      for( ulong i=0UL; i<f->last_batch_cnt; i++ ) f->last_batch[ i ].seq_id = f->next_seq++;
      bam_fuzz_deliver_specs( f, f->last_batch, f->last_batch_cnt, 1UL );
      break;
    }
    case BAM_EVT_DRAIN_QUEUE:
      bam_fuzz_drain_pending_txns( f, 1UL + (ulong)( b & 7U ) );
      bam_fuzz_drain_result_queue( f, 1UL + (ulong)( a & 15U ) );
      if( FD_UNLIKELY( c & 0x80U ) ) {
        uchar coverage = (uchar)( c & 0x7fU );
        if( FD_UNLIKELY( coverage & 0x01U ) ) bam_fuzz_require_outside_slot_path( f, b );
        if( FD_UNLIKELY( coverage & 0x02U ) ) bam_fuzz_require_txn_error_path( f, 0x37U );
        if( FD_UNLIKELY( coverage & 0x08U ) ) bam_fuzz_require_txn_error_path( f, 0x32U );
        if( FD_UNLIKELY( coverage & 0x04U ) ) bam_fuzz_force_result_drop( f, a, b );
      }
      break;
  }

  bam_fuzz_assert_invariants( f );
}

int
LLVMFuzzerInitialize( int *    argc,
                      char *** argv ) {
  putenv( "FD_LOG_BACKTRACE=0" );
  fd_boot( argc, argv );
  fd_log_level_logfile_set( 4 );
  fd_log_level_stderr_set( 4 );
  fd_log_level_flush_set( 4 );
  fd_log_level_core_set( 4 ); /* fail fast on errors */
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );
  g_bam_fuzz_wksp = bam_fuzz_wksp_new_lazy( BAM_FUZZ_WKSP_FOOTPRINT );
  return 0;
}

int
LLVMFuzzerTestOneInput( uchar const * data,
                        ulong         size ) {
  if( FD_UNLIKELY( !size ) ) return 0;
  FD_TEST( g_bam_fuzz_wksp );
  _Bool test_v1 = size==4UL && data[0]==BAM_EVT_SEND_BATCH && data[1]==4U && data[2]==0U && data[3]==128U;

  uint seed = 0xC0DEC0DEU;
  for( ulong i=0UL; i<fd_ulong_min( size, 4UL ); i++ ) seed = ( seed << 8 ) ^ data[ i ];

  g_bam_fuzz_now = 1000000000L + (long)( seed & 0xffffU );

  bam_fuzz_state_t f[1];
  fd_memset( f, 0, sizeof(*f) );
  FD_TEST( bam_fuzz_result_set_join( bam_fuzz_result_set_new( f->durable_result_set ) )==f->durable_result_set );
  FD_TEST( bam_fuzz_sent_set_join( bam_fuzz_sent_set_new( f->sent_set ) )==f->sent_set );
  /* The shared unit fixture defaults to a 4 KiB gRPC buffer.  This pipeline
     checks full outbound result batches, which need the production minimum. */
  fd_bam_tile_t * state = f->state = test_bam_env_create_with_grpc_buf_sz( f->env, g_bam_fuzz_wksp, FD_BAM_GRPC_MIN_BUF_SZ )->state;
  f->bam_out = (bam_fuzz_link_t) {
    .mem    = state->verify_out.mem,
    .mcache = f->env->out_mcache,
    .chunk0 = state->verify_out.chunk0,
    .wmark  = state->verify_out.wmark,
    .depth  = f->env->stem_depths[ state->verify_out.idx ],
  };

  bam_fuzz_link_t dedup_in[ BAM_FUZZ_VERIFY_CNT ];
  for( ulong v=0UL; v<BAM_FUZZ_VERIFY_CNT; v++ ) {
    f->verify[ v ] = bam_fuzz_verify_new( g_bam_fuzz_wksp, &f->bam_out, f->verify_out[ v ], v, BAM_FUZZ_VERIFY_CNT );
    dedup_in[ v ] = f->verify_out[ v ][ 0 ];
  }
  f->dedup_lag = 1UL + (ulong)( (seed>>5) % (2UL*BAM_FUZZ_VERIFY_CNT) );

  *f->pack_cfg = (bam_fuzz_pack_cfg_t){ .use_consumed_cus = 1 };
  for( ulong i=0UL, event_cnt=0UL; i+4UL<=size && event_cnt<BAM_FUZZ_MAX_EVENTS; i+=4UL, event_cnt++ ) {
    if( FD_LIKELY( data[ i ]!=BAM_EVT_PACK_CONFIG ) ) continue;
    uchar a = data[ i+1UL ];
    *f->pack_cfg = (bam_fuzz_pack_cfg_t){ .balanced             = !( a & 1U ),
                                          .use_consumed_cus     = !( a & 2U ),
                                          .crank                = !!( a & 4U ),
                                          .tip_programs_missing = !!( a & 8U ) };
  }

  f->dedup  = bam_fuzz_dedup_new ( g_bam_fuzz_wksp, dedup_in, BAM_FUZZ_VERIFY_CNT, f->dedup_out );
  f->resolv = bam_fuzz_resolv_new( g_bam_fuzz_wksp, &f->dedup_out[0], f->resolv_out );
  f->pack   = bam_fuzz_pack_new  ( g_bam_fuzz_wksp, &f->resolv_out[0], f->pack_out, &f->pack_execle_busy_fseq, f->pack_cfg,
                                   f->state->fee_cfg );
  f->execle = bam_fuzz_execle_new( g_bam_fuzz_wksp, &f->pack_out[ BAM_FUZZ_PACK_OUT_EXECLE ], f->execle_out, f->pack_execle_busy_fseq, f->pack_cfg );
  if( FD_UNLIKELY( f->pack_cfg->use_consumed_cus ) ) bam_fuzz_pack_join_rebates( f->pack, &f->execle_out[ BAM_FUZZ_EXECLE_OUT_PACK ] );

  bam_fuzz_link_t const * motor_bam  = &f->execle_out[ BAM_FUZZ_EXECLE_OUT_MOTOR_BAM ];
  bam_fuzz_link_t const * bam_leader = &f->pack_out  [ BAM_FUZZ_PACK_OUT_BAM_LEADER   ];
  bam_fuzz_link_t const * bam_result = &f->pack_out  [ BAM_FUZZ_PACK_OUT_BAM_RESULT   ];
  state->motor_bam_in_idx = BAM_FUZZ_MOTOR_BAM_IN_IDX;
  state->motor_result_in                        = (fd_bam_in_ctx_t){ .mem = motor_bam->mem,  .chunk0 = motor_bam->chunk0,  .wmark = motor_bam->wmark  };
  state->pack_bam_leader_in_idx = 1UL;
  state->pack_leader_in                         = (fd_bam_in_ctx_t){ .mem = bam_leader->mem, .chunk0 = bam_leader->chunk0, .wmark = bam_leader->wmark };
  state->pack_bam_result_in_idx = 2UL;
  state->pack_result_in                         = (fd_bam_in_ctx_t){ .mem = bam_result->mem, .chunk0 = bam_result->chunk0, .wmark = bam_result->wmark };

  f->next_seq = ( seed << 1 ) | 1U;
  f->current_slot = 100UL + (ulong)( seed & 31U );
  bam_fuzz_set_leader( f, 1000000L, BAM_FUZZ_SLOT_CU_LIMIT, 0U );

  bam_fuzz_ensure_scheduler_stream( f );

  for( ulong i=0UL, event_cnt=0UL; i+4UL<=size && event_cnt<BAM_FUZZ_MAX_EVENTS; event_cnt++ ) {
    uchar k = data[ i++ ];
    uchar a = data[ i++ ];
    uchar b = data[ i++ ];
    uchar c = data[ i++ ];

    if( FD_LIKELY( k<BAM_EVT_KIND_CNT ) ) bam_fuzz_apply_event( f, (bam_evt_kind_t)k, a, b, c );
  }

  bam_fuzz_ensure_scheduler_stream( f );
  bam_fuzz_sync_pack_leader( f );
  bam_fuzz_drain_pending_txns( f, ULONG_MAX );
  bam_fuzz_pump_pack( f, 8UL );
  if( FD_UNLIKELY( test_v1 ) ) FD_TEST( f->execle_output_cnt );
  bam_fuzz_drain_result_queue( f, ULONG_MAX );
  bam_fuzz_assert_invariants( f );

  /* Execle goes last: freeing svm-mini's account cache leaves a free
     region of gigabytes, which deepasan poisons whole on every later
     free that merges into it. */
  bam_fuzz_pack_delete  ( f->pack   );
  bam_fuzz_resolv_delete( f->resolv );
  bam_fuzz_dedup_delete ( f->dedup  );
  for( ulong v=0UL; v<BAM_FUZZ_VERIFY_CNT; v++ ) bam_fuzz_verify_delete( f->verify[ v ] );
  bam_fuzz_execle_delete( f->execle );
  test_bam_env_destroy( f->env );

  fd_wksp_usage_t usage;
  FD_TEST( fd_wksp_usage( g_bam_fuzz_wksp, NULL, 0UL, &usage ) );
  FD_TEST( usage.free_cnt == usage.total_cnt );
  return 0;
}
