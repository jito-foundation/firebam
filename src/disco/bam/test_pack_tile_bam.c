#include "../../ballet/fd_ballet.h"
#include "../../ballet/txn/fd_compact_u16.h"
#include "../metrics/fd_metrics.h"

#include <stddef.h>
#include <stdlib.h>

#if FD_USING_GCC && __GNUC__ >= 15
#pragma GCC diagnostic ignored "-Wunterminated-string-initialization"
#endif

FD_IMPORT_BINARY( test_pack_tile_sample_vote, "src/disco/pack/sample_vote.bin" );
FD_IMPORT_BINARY( test_pack_tile_non_vote,    "src/ballet/txn/fixtures/transaction2.bin" );

/* Stub fd_pack entry points so BAM tile tests can exercise pack-tile
   bookkeeping without building a full fd_pack instance. */
#define fd_pack_delete_transaction test_fd_pack_delete_transaction
#define fd_pack_insert_txn_init test_fd_pack_insert_txn_init
#define fd_pack_insert_txn_fini test_fd_pack_insert_txn_fini
#define fd_pack_insert_txn_cancel test_fd_pack_insert_txn_cancel
#define fd_pack_insert_bundle_fini test_fd_pack_insert_bundle_fini
#define fd_pack_insert_bundle_reject_txn_idx test_fd_pack_insert_bundle_reject_txn_idx
#define fd_pack_insert_bundle_cancel test_fd_pack_insert_bundle_cancel
#define fd_pack_contains_bam_bundle test_fd_pack_contains_bam_bundle
#define fd_pack_delete_bam_bundle test_fd_pack_delete_bam_bundle
#define fd_pack_bam_needs_room test_fd_pack_bam_needs_room
#define fd_pack_pop_deferred_bam_bundle test_fd_pack_pop_deferred_bam_bundle
#define fd_pack_delete_non_bam_bundles test_fd_pack_delete_non_bam_bundles
/* The tip crank signs initializers through the sign tile. */
#define fd_keyguard_client_sign test_fd_keyguard_client_sign
#include "../pack/fd_pack_tile.c"
#undef fd_keyguard_client_sign
#undef fd_pack_delete_non_bam_bundles
#undef fd_pack_pop_deferred_bam_bundle
#undef fd_pack_bam_needs_room
#undef fd_pack_delete_bam_bundle
#undef fd_pack_contains_bam_bundle
#undef fd_pack_insert_bundle_cancel
#undef fd_pack_insert_bundle_reject_txn_idx
#undef fd_pack_insert_bundle_fini
#undef fd_pack_insert_txn_cancel
#undef fd_pack_insert_txn_fini
#undef fd_pack_insert_txn_init
#undef fd_pack_delete_transaction

int fd_pack_insert_bundle_fini( fd_pack_t *, fd_txn_e_t * const *, ulong, ulong,
                                int, void const *, ulong * );
ulong fd_pack_insert_bundle_reject_txn_idx( fd_pack_t const * );
fd_txn_e_t * fd_pack_insert_txn_init( fd_pack_t * );
int fd_pack_insert_txn_fini( fd_pack_t *, fd_txn_e_t *, ulong, ulong * );
void fd_pack_insert_txn_cancel( fd_pack_t *, fd_txn_e_t * );
ulong fd_pack_delete_transaction( fd_pack_t *, fd_ed25519_sig_t const * );
void fd_pack_insert_bundle_cancel( fd_pack_t *, fd_txn_e_t * const *, ulong );
int fd_pack_contains_bam_bundle( fd_pack_t const *, fd_ed25519_sig_t const *, uint, ushort, int );
ulong fd_pack_delete_bam_bundle( fd_pack_t *, fd_ed25519_sig_t const *, uint, ushort );
int fd_pack_bam_needs_room( fd_pack_t const *, ulong );
ulong fd_pack_pop_deferred_bam_bundle( fd_pack_t *, fd_ed25519_sig_t *, uint *, ushort * );
ulong fd_pack_delete_non_bam_bundles( fd_pack_t * );

#include "../topo/fd_topob.h"
#include "fd_bam_vote.h"

static ulong test_crank_sign_cnt;

void
test_fd_keyguard_client_sign( fd_keyguard_client_t * client,
                              uchar *                signature,
                              uchar const *          sign_data,
                              ulong                  sign_data_len,
                              int                    sign_type ) {
  (void)client; (void)sign_data; (void)sign_data_len;
  FD_TEST( sign_type==FD_KEYGUARD_SIGN_TYPE_ED25519 );
  test_crank_sign_cnt++;
  for( ulong i=0UL; i<FD_ED25519_SIG_SZ; i++ ) signature[ i ] = (uchar)( 0xC0UL+test_crank_sign_cnt+i );
}

static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0UL ) ] __attribute__((aligned( FD_METRICS_ALIGN )));

static ulong             test_delete_call_cnt;
static fd_ed25519_sig_t  test_delete_last_sig[1];
static ulong             test_bundle_cancel_call_cnt;
static ulong             test_bundle_cancel_last_txn_cnt;
static ulong             test_insert_fini_call_cnt;
static int               test_insert_fini_use_real_pack;
static int               test_delete_use_real_pack;
static int               test_cancel_use_real_pack;
static int               test_txn_use_real_pack;
static int               test_delete_before_insert_fini;
static ulong             test_insert_txn_init_call_cnt;
static ulong             test_insert_txn_fini_call_cnt;
static ulong             test_insert_txn_cancel_call_cnt;
static fd_txn_e_t        test_insert_txn_slot[1];
static fd_pack_ctx_t *    test_query_ctx;

/* Models fd_pack's signature map for the fake pack.  Everything reachable
   through the fake pack got there by being tracked, so the base model is
   "some pending bam_work item has this sig0" -- the invariant the tile
   relies on.  The one state that cannot express is pack having evicted a
   bundle the tile still tracks, so evictions are staged explicitly and
   override the base.

     (pending bam_work sig0s) & ~staged evictions

   Occupancy the tile never tracked -- a mempool copy of a bundle's leading
   transaction, or another bundle carrying it in a non-leading position --
   is covered by the tests that attach a real fd_pack. */
#define TEST_PACK_STAGED_SIG_CAP 8UL
static fd_ed25519_sig_t  test_pack_evicted_sigs[ TEST_PACK_STAGED_SIG_CAP ];
static ulong             test_pack_evicted_sig_cnt;

/* An insert puts the signature back into pack, so it stops reading as
   evicted. */
static void
test_pack_clear_evicted_sig( void const * sig ) {
  for( ulong i=0UL; i<test_pack_evicted_sig_cnt; i++ ) {
    if( FD_LIKELY( memcmp( test_pack_evicted_sigs[ i ], sig, sizeof(fd_ed25519_sig_t) ) ) ) continue;
    fd_memcpy( test_pack_evicted_sigs[ i ],
               test_pack_evicted_sigs[ --test_pack_evicted_sig_cnt ],
               sizeof(fd_ed25519_sig_t) );
    return;
  }
}

#define TEST_PACK_TILE_MCACHE_DEPTH  16UL
/* Room for a full mcache of results, so every result still in the
   mcache is also intact in the dcache. */
#define TEST_PACK_TILE_DCACHE_CHUNKS ((TEST_PACK_TILE_MCACHE_DEPTH+1UL)*((sizeof(fd_bam_bundle_result_t)+FD_CHUNK_SZ-1UL)/FD_CHUNK_SZ))
#define TEST_PACK_TILE_BAM_WORK_CAP   8UL
#define TEST_D18_INSTR_ACCT_CNT       (FD_TXN_INSTR_ACCT_MAX+1UL)

int
test_fd_pack_contains_bam_bundle( fd_pack_t const *        pack,
                                  fd_ed25519_sig_t const * sig0,
                                  uint                     seq_id,
                                  ushort                   scheduler_gen,
                                  int                      match_identity ) {
  if( FD_UNLIKELY( test_insert_fini_use_real_pack ) )
    return fd_pack_contains_bam_bundle( pack, sig0, seq_id, scheduler_gen, match_identity );
  for( ulong i=0UL; i<test_pack_evicted_sig_cnt; i++ )
    if( FD_UNLIKELY( !memcmp( test_pack_evicted_sigs[ i ], sig0, sizeof(fd_ed25519_sig_t) ) ) ) return 0;
  if( FD_UNLIKELY( !test_query_ctx ) ) return 0;
  for( ulong i=0UL; i<test_query_ctx->bam_work_cnt; i++ ) {
    pack_bam_work_t const * work = &test_query_ctx->bam_work[ i ];
    if( FD_LIKELY( memcmp( work->sig[ 0 ], sig0, sizeof(fd_ed25519_sig_t) ) ) ) continue;
    if( FD_LIKELY( !match_identity ||
                   ( work->seq_id==seq_id && work->scheduler_gen==scheduler_gen ) ) ) return 1;
  }
  return 0;
}

ulong
test_fd_pack_delete_transaction( fd_pack_t *                 pack,
                                 fd_ed25519_sig_t const *    sig0 ) {
  test_delete_call_cnt++;
  if( FD_UNLIKELY( !sig0 ) ) return 1UL;
  fd_memcpy( test_delete_last_sig, sig0, sizeof(fd_ed25519_sig_t) );
  if( FD_UNLIKELY( test_delete_use_real_pack ) )
    return fd_pack_delete_transaction( pack, sig0 );
  return 1UL;
}

ulong
test_fd_pack_delete_bam_bundle( fd_pack_t *              pack,
                                fd_ed25519_sig_t const * sig0,
                                uint                     seq_id,
                                ushort                   scheduler_gen ) {
  test_delete_call_cnt++;
  if( FD_UNLIKELY( !sig0 ) ) return 1UL;
  fd_memcpy( test_delete_last_sig, sig0, sizeof(fd_ed25519_sig_t) );
  if( FD_UNLIKELY( test_delete_use_real_pack ) )
    return fd_pack_delete_bam_bundle( pack, sig0, seq_id, scheduler_gen );
  return 1UL;
}

int
test_fd_pack_bam_needs_room( fd_pack_t const * pack,
                             ulong             txn_cnt ) {
  return test_insert_fini_use_real_pack ? fd_pack_bam_needs_room( pack, txn_cnt ) : 0;
}

ulong
test_fd_pack_pop_deferred_bam_bundle( fd_pack_t *        pack,
                                      fd_ed25519_sig_t * out_sig0,
                                      uint *             out_seq_id,
                                      ushort *           out_scheduler_gen ) {
  return test_delete_use_real_pack
      ? fd_pack_pop_deferred_bam_bundle( pack, out_sig0, out_seq_id, out_scheduler_gen )
      : 0UL;
}

ulong
test_fd_pack_delete_non_bam_bundles( fd_pack_t * pack ) {
  return test_delete_use_real_pack ? fd_pack_delete_non_bam_bundles( pack ) : 0UL;
}

fd_txn_e_t *
test_fd_pack_insert_txn_init( fd_pack_t * pack ) {
  test_insert_txn_init_call_cnt++;
  if( FD_UNLIKELY( test_txn_use_real_pack ) ) return fd_pack_insert_txn_init( pack );
  fd_memset( test_insert_txn_slot, 0, sizeof(test_insert_txn_slot) );
  return test_insert_txn_slot;
}

int
test_fd_pack_insert_txn_fini( fd_pack_t  * pack,
                              fd_txn_e_t * txn,
                              ulong        expires_at,
                              ulong *      delete_cnt ) {
  test_insert_txn_fini_call_cnt++;
  if( FD_UNLIKELY( test_txn_use_real_pack ) ) return fd_pack_insert_txn_fini( pack, txn, expires_at, delete_cnt );
  FD_TEST( txn==test_insert_txn_slot );
  *delete_cnt = 0UL;
  return FD_PACK_INSERT_ACCEPT_NONVOTE_ADD;
}

void
test_fd_pack_insert_txn_cancel( fd_pack_t *  pack,
                                fd_txn_e_t * txn ) {
  test_insert_txn_cancel_call_cnt++;
  if( FD_UNLIKELY( test_txn_use_real_pack ) ) fd_pack_insert_txn_cancel( pack, txn );
}

int
test_fd_pack_insert_bundle_fini( fd_pack_t          * pack,
                                 fd_txn_e_t * const * bundle,
                                 ulong                txn_cnt,
                                 ulong                expires_at,
                                 int                  initializer_bundle,
                                 void const *         bundle_meta,
                                 ulong *              delete_cnt ) {
  test_insert_fini_call_cnt++;
  test_delete_before_insert_fini = !!test_delete_call_cnt;
  /* A successful insert puts the bundle back into pack, so it must stop
     reading as evicted -- otherwise the model would keep reporting a
     transaction that is demonstrably there as missing. */
  if( FD_LIKELY( bundle && txn_cnt ) ) {
    fd_txn_p_t const * txnp = bundle[ 0 ]->txnp;
    test_pack_clear_evicted_sig( fd_txn_get_signatures( TXN(txnp), txnp->payload ) );
  }
  if( FD_UNLIKELY( test_insert_fini_use_real_pack ) )
    return fd_pack_insert_bundle_fini( pack, bundle, txn_cnt, expires_at, initializer_bundle, bundle_meta, delete_cnt );
  *delete_cnt = 0UL;
  return FD_PACK_INSERT_ACCEPT_NONVOTE_ADD;
}

ulong
test_fd_pack_insert_bundle_reject_txn_idx( fd_pack_t const * pack ) {
  if( FD_UNLIKELY( test_insert_fini_use_real_pack ) ) return fd_pack_insert_bundle_reject_txn_idx( pack );
  return ULONG_MAX;
}

void
test_fd_pack_insert_bundle_cancel( fd_pack_t *          pack,
                                   fd_txn_e_t * const * bundle,
                                   ulong                txn_cnt ) {
  test_bundle_cancel_call_cnt++;
  test_bundle_cancel_last_txn_cnt = txn_cnt;
  if( test_cancel_use_real_pack ) fd_pack_insert_bundle_cancel( pack, bundle, txn_cnt );
}

typedef struct {
  fd_frag_meta_t *  mcache;
  void *            dcache_mem;
  uchar *           dcache;
  fd_frag_meta_t *  mcaches[ 4 ];
  ulong             seqs[ 4 ];
  ulong             depths[ 4 ];
  ulong             cr_avail[ 4 ];
  ulong             min_cr_avail;
  int              out_reliable[ 4 ];
  fd_stem_context_t stem;
} test_pack_tile_out_t;

typedef struct {
  uchar          pad[ FD_PACK_PENDING_TXN_CNT_OFF ];
  ulong          pending_txn_cnt;
  ulong          bundle_evicted_cnt;
  pack_bam_work_t bam_work[ TEST_PACK_TILE_BAM_WORK_CAP ];
  pack_bam_sig_ele_t bam_sig_pool[ TEST_PACK_TILE_BAM_WORK_CAP*FD_PACK_MAX_TXN_PER_BUNDLE ];
  uchar bam_sig_map_mem[ 1024UL ] __attribute__((aligned(128)));
} test_fake_pack_t;

FD_STATIC_ASSERT( offsetof( test_fake_pack_t, pending_txn_cnt )==FD_PACK_PENDING_TXN_CNT_OFF,
                  test_fake_pack_pending_txn_cnt_off );
FD_STATIC_ASSERT( offsetof( test_fake_pack_t, bundle_evicted_cnt )==FD_PACK_BUNDLE_EVICTED_CNT_OFF,
                  test_fake_pack_bundle_evicted_cnt_off );

static void
test_pack_stage_missing_sig( void const * sig ) {
  FD_TEST( test_pack_evicted_sig_cnt<TEST_PACK_STAGED_SIG_CAP );
  fd_memcpy( test_pack_evicted_sigs[ test_pack_evicted_sig_cnt++ ], sig, sizeof(fd_ed25519_sig_t) );
}

typedef struct {
  test_pack_tile_out_t out[1];
  test_fake_pack_t     fake_pack[1];
  fd_bam_fee_cfg_t     fee_cfg[1];
  fd_pack_ctx_t        ctx[1];
} test_pack_tile_harness_t;

static void
test_pack_tile_out_new( test_pack_tile_out_t * out ) {
  fd_memset( out, 0, sizeof(*out) );

  out->mcache = aligned_alloc( alignof(fd_frag_meta_t), 4UL * TEST_PACK_TILE_MCACHE_DEPTH * sizeof(fd_frag_meta_t) );
  FD_TEST( out->mcache );
  fd_memset( out->mcache, 0, 4UL * TEST_PACK_TILE_MCACHE_DEPTH * sizeof(fd_frag_meta_t) );

  ulong dcache_data_sz   = TEST_PACK_TILE_DCACHE_CHUNKS * FD_CHUNK_SZ;
  ulong dcache_footprint = fd_dcache_footprint( dcache_data_sz, 0UL );
  out->dcache_mem = aligned_alloc( fd_dcache_align(), dcache_footprint );
  FD_TEST( out->dcache_mem );
  out->dcache = fd_dcache_join( fd_dcache_new( out->dcache_mem, dcache_data_sz, 0UL ) );
  FD_TEST( out->dcache );

  for( ulong i=0UL; i<4UL; i++ ) {
    out->mcaches[i] = out->mcache+i*TEST_PACK_TILE_MCACHE_DEPTH;
    out->depths[i] = TEST_PACK_TILE_MCACHE_DEPTH;
    out->cr_avail[i] = ULONG_MAX;
    out->out_reliable[i] = 1;
  }
  out->min_cr_avail = ULONG_MAX;
  out->stem = (fd_stem_context_t){
    .mcaches             = out->mcaches,
    .seqs                = out->seqs,
    .depths              = out->depths,
    .cr_avail            = out->cr_avail,
    .min_cr_avail        = &out->min_cr_avail,
    .cr_decrement_amount = 0UL,
    .out_reliable        = out->out_reliable,
  };
}

static void
test_pack_tile_out_delete( test_pack_tile_out_t * out ) {
  FD_TEST( fd_dcache_delete( fd_dcache_leave( out->dcache ) ) );
  free( out->dcache_mem );
  free( out->mcache );
  fd_memset( out, 0, sizeof(*out) );
}

/* Pack publishes each result on bam_result_out as soon as it is known.
   A test reads what an action published as the out sequence numbers it
   advanced: test_pack_tile_result_cnt before and after, then
   test_pack_tile_result for each new seq. */
static ulong
test_pack_tile_result_cnt( test_pack_tile_harness_t const * h ) {
  return h->out->seqs[ h->ctx->bam_result_out.out_idx ];
}

static fd_bam_bundle_result_t const *
test_pack_tile_result( test_pack_tile_harness_t const * h,
                       ulong                            seq ) {
  test_pack_tile_out_t const * out = h->out;
  ulong                        idx = h->ctx->bam_result_out.out_idx;
  FD_TEST( seq<out->seqs[ idx ] && out->seqs[ idx ]-seq<=out->depths[ idx ] );
  fd_frag_meta_t const * meta = &out->mcaches[ idx ][ fd_mcache_line_idx( seq, out->depths[ idx ] ) ];
  FD_TEST( meta->seq==seq && meta->sz==sizeof(fd_bam_bundle_result_t) );
  return fd_chunk_to_laddr_const( h->ctx->bam_result_out.mem, meta->chunk );
}

static fd_bam_bundle_result_t const *
test_pack_tile_last_result( test_pack_tile_harness_t const * h ) {
  FD_TEST( test_pack_tile_result_cnt( h ) );
  return test_pack_tile_result( h, test_pack_tile_result_cnt( h )-1UL );
}

/* An out link 0 into the harness dcache for frags of up to mtu bytes. */
static fd_pack_out_ctx_t
test_pack_tile_result_out( test_pack_tile_out_t const * out,
                           ulong                        mtu ) {
  fd_wksp_t * mem    = (fd_wksp_t *)out->dcache;
  ulong       chunk0 = fd_dcache_compact_chunk0( mem, out->dcache );
  return (fd_pack_out_ctx_t){
    .out_idx = 0UL,
    .mem    = mem,
    .chunk0 = chunk0,
    .wmark  = fd_dcache_compact_wmark( mem, out->dcache, mtu ),
    .chunk  = chunk0,
  };
}

static fd_bam_bundle_result_t const *
test_pack_tile_assert_result( fd_bam_bundle_result_t const * res,
                              uint                           seq_id,
                              ulong                          slot,
                              uchar                          txn_cnt,
                              uint                           scheduling_error,
                              uchar                          transaction_err_count ) {
  FD_TEST( res->seq_id == seq_id );
  FD_TEST( res->slot == slot );
  FD_TEST( res->bundle_txn_cnt == txn_cnt );
  FD_TEST( res->scheduling_error == scheduling_error );
  FD_TEST( res->transaction_err_count == transaction_err_count );
  FD_TEST( !res->execution_success ); /* pack only answers work that never committed */
  return res;
}

static fd_bam_bundle_result_t const *
test_pack_tile_assert_last_result( test_pack_tile_harness_t const * h,
                                   uint                             seq_id,
                                   ulong                            slot,
                                   uchar                            txn_cnt,
                                   uint                             scheduling_error,
                                   uchar                            transaction_err_count ) {
  return test_pack_tile_assert_result( test_pack_tile_last_result( h ), seq_id, slot, txn_cnt,
                                       scheduling_error, transaction_err_count );
}

static void
test_pack_tile_assert_deleted_sig( void const * expected ) {
  FD_TEST( test_delete_call_cnt == 1UL );
  FD_TEST( 0 == memcmp( test_delete_last_sig, expected, sizeof(fd_ed25519_sig_t) ) );
}

static void
test_pack_tile_harness_new( test_pack_tile_harness_t * h ) {
  fd_memset( h, 0, sizeof(*h) );
  test_delete_call_cnt = 0UL;
  fd_memset( test_delete_last_sig, 0, sizeof(test_delete_last_sig) );
  test_bundle_cancel_call_cnt     = 0UL;
  test_bundle_cancel_last_txn_cnt = 0UL;
  test_insert_fini_call_cnt       = 0UL;
  test_insert_fini_use_real_pack  = 0;
  test_delete_use_real_pack       = 0;
  test_cancel_use_real_pack       = 0;
  test_txn_use_real_pack          = 0;
  test_delete_before_insert_fini  = 0;
  test_insert_txn_init_call_cnt   = 0UL;
  test_insert_txn_fini_call_cnt   = 0UL;
  test_insert_txn_cancel_call_cnt = 0UL;
  test_pack_evicted_sig_cnt       = 0UL;
  fd_memset( test_insert_txn_slot, 0, sizeof(test_insert_txn_slot) );
  test_pack_tile_out_new( h->out );

  for( ulong i=0UL; i<FD_PACK_BAM_RECENT_SLOT_CNT; i++ ) h->ctx->bam_recent_slot[ i ].slot = ULONG_MAX;

  h->ctx->pack                     = fd_type_pun( h->fake_pack );
  h->ctx->bam_work                 = h->fake_pack->bam_work;
  h->ctx->bam_work_max             = TEST_PACK_TILE_BAM_WORK_CAP;
  h->ctx->bam_sig_pool             = h->fake_pack->bam_sig_pool;
  {
    ulong chain_cnt = pack_tile_bam_sig_map_chain_cnt( TEST_PACK_TILE_BAM_WORK_CAP );
    FD_TEST( pack_bam_sig_map_footprint( chain_cnt )<=sizeof(h->fake_pack->bam_sig_map_mem) );
    h->ctx->bam_sig_map = pack_bam_sig_map_join( pack_bam_sig_map_new( h->fake_pack->bam_sig_map_mem, chain_cnt, 0UL ) );
    FD_TEST( h->ctx->bam_sig_map );
  }
  h->ctx->max_pending_transactions = TEST_PACK_TILE_BAM_WORK_CAP;
  fd_clock_tile_init( h->ctx->clock );
  h->ctx->leader_slot              = ULONG_MAX;
  h->ctx->leader_bank_seq          = ULONG_MAX;
  h->ctx->update_parent_bank->slot = ULONG_MAX;
  h->ctx->highest_observed_block_height    = 0UL;
  h->ctx->bam_result_out           = test_pack_tile_result_out( h->out, sizeof(fd_bam_bundle_result_t) );
  h->ctx->bam_stem                 = &h->out->stem; /* as before_credit saves it */
  h->ctx->bam_fee_cfg              = h->fee_cfg;
  test_query_ctx                   = h->ctx;
}

static void
test_pack_tile_harness_delete( test_pack_tile_harness_t * h ) {
  if( FD_LIKELY( test_query_ctx==h->ctx ) ) test_query_ctx = NULL;
  test_pack_tile_out_delete( h->out );
  fd_memset( h, 0, sizeof(*h) );
}

/* Real Pack with the tile's bundle metadata.  The caller owns *mem. */
static fd_pack_t *
test_pack_tile_real_pack_new( ulong      depth,
                              ulong      bank_cnt,
                              fd_rng_t * rng,
                              void **    mem ) {
  fd_pack_limits_t limits = {
    .max_cost_per_block=FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND,
    .max_write_cost_per_acct=FD_PACK_MAX_WRITE_COST_PER_ACCT_LOWER_BOUND,
    .max_data_bytes_per_block=FD_PACK_MAX_DATA_PER_BLOCK,
    .max_txn_per_microblock=FD_PACK_MAX_TXN_PER_BUNDLE,
    .max_microblocks_per_block=1024UL,
    .max_allocated_data_per_block=FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK,
    .max_v1_account_locks=MAX_TX_ACCOUNT_LOCKS_V0,
  };
  ulong sz = fd_pack_footprint( depth, BUNDLE_META_SZ, bank_cnt, &limits );
  *mem = aligned_alloc( fd_pack_align(), fd_ulong_align_up( sz, fd_pack_align() ) );
  FD_TEST( *mem );
  fd_pack_t * pack = fd_pack_join( fd_pack_new( *mem, depth, BUNDLE_META_SZ, bank_cnt, &limits, NULL, 0UL, rng ) );
  FD_TEST( pack );
  fd_pack_set_rotation_end_ns( pack, LONG_MAX ); /* As test_pack.c: arrivals are fresh */
  return pack;
}

/* Points the harness at a real fd_pack.  Returns the backing allocation,
   which the caller frees after test_pack_tile_harness_delete. */
static void *
test_pack_tile_bam_attach_real_pack( test_pack_tile_harness_t * h,
                                     fd_rng_t *                 rng,
                                     ulong                      pack_depth ) {
  void * pack_mem;
  FD_TEST( fd_rng_join( fd_rng_new( rng, 0U, 0UL ) ) );
  h->ctx->pack                        = test_pack_tile_real_pack_new( pack_depth, 1UL, rng, &pack_mem );
  h->ctx->bam_pack_bundle_evicted_cnt = fd_pack_bundle_evicted_cnt( h->ctx->pack );
  test_insert_fini_use_real_pack      = 1;
  test_delete_use_real_pack           = 1;
  return pack_mem;
}

static void
test_pack_tile_bam_leader_state_is_rate_limited( void ) {
  test_pack_tile_harness_t h[1];
  test_pack_tile_harness_new( h );

  test_pack_tile_out_t * out = h->out;
  h->ctx->bam_leader_out = test_pack_tile_result_out( out, sizeof(fd_bam_leader_state_t) );

  long now_ticks = fd_tickcount();
  long now_ns    = pack_tile_wallclock_from_ticks( h->ctx, now_ticks );
  h->ctx->leader_slot = 42UL;
  h->ctx->slot_end_ns = now_ns + (long)1280e6;
  h->ctx->limits.slot_max_cost = 1000UL;
  h->ctx->_became_leader->slot_start_ns    = now_ns;
  h->ctx->_became_leader->tick_duration_ns = (ulong)20e6;
  h->ctx->_became_leader->ticks_per_slot   = 64UL;

  pack_tile_publish_bam_leader_state( h->ctx, &out->stem, now_ticks );
  FD_TEST( out->seqs[ 0 ]==1UL );
  FD_TEST( h->ctx->last_bam_leader_state.slot==42UL );
  FD_TEST( h->ctx->last_bam_leader_state.tick==0U );
  FD_TEST( h->ctx->last_bam_leader_state.slot_cu_budget_remaining==1000U );
  long next_sample = h->ctx->bam_leader_state_next_publish_ticks;
  FD_TEST( next_sample>now_ticks );

  /* The internal fresh-work transition bypasses the rate gate. */
  h->ctx->limits.slot_max_cost = 900UL;
  h->ctx->bam_current_slot_has_bam_work = 1U;
  pack_tile_publish_bam_leader_state( h->ctx, &out->stem, now_ticks );
  FD_TEST( out->seqs[ 0 ]==2UL );
  FD_TEST( h->ctx->last_bam_leader_state.current_slot_has_bam_work==1U );
  FD_TEST( h->ctx->last_bam_leader_state.slot_cu_budget_remaining==900U );

  h->ctx->limits.slot_max_cost = 800UL;
  next_sample = h->ctx->bam_leader_state_next_publish_ticks;
  pack_tile_publish_bam_leader_state( h->ctx, &out->stem, next_sample-1L );
  FD_TEST( out->seqs[ 0 ]==2UL );

  /* The 5 ms deadline publishes the latest cost even within the same
     20 ms test tick. */
  pack_tile_publish_bam_leader_state( h->ctx, &out->stem, next_sample );
  FD_TEST( out->seqs[ 0 ]==3UL );
  FD_TEST( h->ctx->last_bam_leader_state.tick==0U );
  FD_TEST( h->ctx->last_bam_leader_state.slot_cu_budget_remaining==800U );

  /* An unchanged sample advances the deadline without publishing. */
  long unchanged_sample = h->ctx->bam_leader_state_next_publish_ticks;
  pack_tile_publish_bam_leader_state( h->ctx, &out->stem, unchanged_sample );
  FD_TEST( out->seqs[ 0 ]==3UL );
  FD_TEST( h->ctx->bam_leader_state_next_publish_ticks>unchanged_sample );

  /* A slot transition also remains immediate. */
  h->ctx->leader_slot = 43UL;
  pack_tile_publish_bam_leader_state( h->ctx, &out->stem, unchanged_sample );
  FD_TEST( out->seqs[ 0 ]==4UL );
  FD_TEST( h->ctx->last_bam_leader_state.slot==43UL );

  test_pack_tile_harness_delete( h );
}

/* Scans bam_work for a sig0 without bam_sig_map, so tests can check
   the tracked work independently of its index. */

static inline ulong
pack_tile_bam_work_find_by_sig0( fd_pack_ctx_t const * ctx,
                                 void const *          sig0 ) {
  for( ulong i=0UL; i<ctx->bam_work_cnt; i++ ) {
    if( FD_LIKELY( memcmp( ctx->bam_work[ i ].sig[ 0 ], sig0, sizeof(fd_ed25519_sig_t) ) ) ) continue;
    return i;
  }
  return ctx->bam_work_cnt;
}

/* Appends BAM work, refusing to create a second entry for a sig0 already
   tracked.  The tile's own append does not check this -- see the comment
   on pack_tile_append_bam_work -- so this exists purely so tests can stage
   work items without accidentally building an impossible bam_work state. */

static inline int
pack_tile_track_bam_work( fd_pack_ctx_t * ctx,
                          void const *    sigs,
                          long            first_rx_ts_ns,
                          uint            seq_id,
                          ushort          scheduler_gen,
                          ulong           max_schedule_slot,
                          ulong           blockhash_height,
                          uchar           txn_cnt ) {
  if( FD_UNLIKELY( pack_tile_bam_work_find_by_sig0( ctx, sigs )<ctx->bam_work_cnt ) ) return 0;
  return pack_tile_append_bam_work( ctx, sigs, first_rx_ts_ns, seq_id, scheduler_gen, max_schedule_slot, blockhash_height, txn_cnt );
}

static void
test_pack_tile_bam_fee_meta_seqlock_keeps_last_snapshot( void ) {
  test_pack_tile_harness_t h[1];
  test_pack_tile_harness_new( h );

  fd_bam_fee_cfg_t * cfg = h->fee_cfg;
  pack_tile_refresh_bam_fee_meta( h->ctx );

  uchar builder_pubkey0[ 32 ];
  uchar builder_pubkey1[ 32 ];
  for( ulong i=0UL; i<sizeof(builder_pubkey0); i++ ) {
    builder_pubkey0[ i ] = (uchar)( 0x10U + i );
    builder_pubkey1[ i ] = (uchar)( 0x80U + i );
  }

  fd_memcpy( cfg->builder_pubkey, builder_pubkey0, sizeof(builder_pubkey0) );
  cfg->builder_commission = 35U;
  cfg->version            = 1U;
  pack_tile_refresh_bam_fee_meta( h->ctx );
  FD_TEST( h->ctx->bam_fee_cfg_version == 1U );
  FD_TEST( h->ctx->bam_fee_meta->commission == 35UL );
  FD_TEST( 0==memcmp( h->ctx->bam_fee_meta->commission_pubkey->b, builder_pubkey0, sizeof(builder_pubkey0) ) );

  fd_memcpy( cfg->builder_pubkey, builder_pubkey1, sizeof(builder_pubkey1) );
  cfg->builder_commission = 99U;
  cfg->version            = fd_uint_set_bit( 1U, 31 );
  pack_tile_refresh_bam_fee_meta( h->ctx );
  FD_TEST( h->ctx->bam_fee_cfg_version == 1U );
  FD_TEST( h->ctx->bam_fee_meta->commission == 35UL );
  FD_TEST( 0==memcmp( h->ctx->bam_fee_meta->commission_pubkey->b, builder_pubkey0, sizeof(builder_pubkey0) ) );

  cfg->version = 2U;
  pack_tile_refresh_bam_fee_meta( h->ctx );
  FD_TEST( h->ctx->bam_fee_cfg_version == 2U );
  FD_TEST( h->ctx->bam_fee_meta->commission == 99UL );
  FD_TEST( 0==memcmp( h->ctx->bam_fee_meta->commission_pubkey->b, builder_pubkey1, sizeof(builder_pubkey1) ) );

  fd_memset( cfg->builder_pubkey, 0, sizeof(cfg->builder_pubkey) );
  cfg->version = 3U;
  pack_tile_refresh_bam_fee_meta( h->ctx );
  FD_TEST( h->ctx->bam_fee_cfg_version == 3U );
  FD_TEST( h->ctx->bam_fee_meta->commission == 99UL );
  FD_TEST( fd_mem_iszero( h->ctx->bam_fee_meta->commission_pubkey->b, sizeof(builder_pubkey1) ) );

  test_pack_tile_harness_delete( h );
}

static void
test_pack_tile_fill_sig( uchar sig[ static FD_ED25519_SIG_SZ ],
                         uchar seed ) {
  for( ulong i=0UL; i<sizeof(fd_ed25519_sig_t); i++ ) sig[ i ] = (uchar)( seed + i );
}

static void
test_pack_tile_make_v1_txn( fd_txn_p_t * txnp,
                            uchar        signature_seed ) {
  fd_memset( txnp, 0, sizeof(*txnp) );

  uchar * p = txnp->payload;
  *p++ = 0x80U | FD_TXN_V1;
  *p++ = 1U; /* signature count */
  *p++ = 0U; /* readonly signed accounts */
  *p++ = 1U; /* readonly unsigned accounts: program */
  fd_memset( p, 0, 4UL ); /* transaction config mask */
  p += 4UL;
  fd_memset( p, 3, FD_TXN_BLOCKHASH_SZ );
  p += FD_TXN_BLOCKHASH_SZ;
  *p++ = 1U; /* instruction count */
  *p++ = 2U; /* account count */
  fd_memset( p, 4, FD_TXN_ACCT_ADDR_SZ ); /* fee payer */
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memset( p, 5, FD_TXN_ACCT_ADDR_SZ ); /* program */
  p += FD_TXN_ACCT_ADDR_SZ;
  *p++ = 1U; /* program id index */
  *p++ = 1U; /* instruction account count */
  *p++ = 0U; /* instruction data size, little endian */
  *p++ = 0U;
  *p++ = 0U; /* fee payer account index */
  test_pack_tile_fill_sig( p, signature_seed );
  p += FD_TXN_SIGNATURE_SZ;

  txnp->payload_sz = (ushort)( p-txnp->payload );
  FD_TEST( fd_txn_parse( txnp->payload, txnp->payload_sz, TXN(txnp), NULL ) );
  FD_TEST( TXN(txnp)->transaction_version==FD_TXN_V1 );
  FD_TEST( TXN(txnp)->signature_off>1U );
}

/* Retaining selected initializer metadata across a mode switch can apply the
   old source's fee configuration to new work.  Retire it at both mode edges. */
static void
test_pack_tile_bam_mode_edges_retire_pending_initializer( void ) {
  test_pack_tile_harness_t h[ 1 ];
  ulong                    bam_status = 0UL;
  fd_ed25519_sig_t         normal_initializer_sig[ 1 ];
  fd_ed25519_sig_t         bam_initializer_sig[ 1 ];

  test_pack_tile_harness_new( h );
  test_pack_tile_fill_sig( *normal_initializer_sig, 41U );
  test_pack_tile_fill_sig( *bam_initializer_sig,    81U );

  h->ctx->bam_status_fseq          = &bam_status;
  h->ctx->bam_override_snapshot    = 0;
  h->ctx->crank->enabled           = 1;
  h->ctx->crank->ib_inserted       = 1;
  h->ctx->bam_prev_config_before_ib->discriminator = 1UL;
  h->ctx->crank->prev_config->discriminator           = 2UL;
  fd_memcpy( h->ctx->crank->last_sig, normal_initializer_sig, sizeof(fd_ed25519_sig_t) );

  /* Signature-wide initializer deletion can also remove a pending BAM copy
     without advancing fd_pack's autonomous-eviction counter. */
  FD_TEST( pack_tile_track_bam_work( h->ctx, normal_initializer_sig, 0L,
                                     71U, 3U, 100UL, 100UL, 1U ) );
  test_pack_stage_missing_sig( normal_initializer_sig );

  /* Re-observing one mode leaves its pending initializer alone. */
  FD_TEST( pack_tile_snapshot_bam_override( h->ctx )==0 );
  FD_TEST( test_delete_call_cnt==0UL );
  FD_TEST( h->ctx->bam_work_cnt==1UL );

  /* Activation retires the pending normal/Block Engine initializer and
     reconciles the BAM copy deleted as collateral. */
  bam_status = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
  FD_TEST( pack_tile_snapshot_bam_override( h->ctx )==1 );
  FD_TEST( test_delete_call_cnt==1UL );
  FD_TEST( !memcmp( test_delete_last_sig, normal_initializer_sig, sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( !h->ctx->crank->ib_inserted );
  FD_TEST( h->ctx->crank->prev_config->discriminator==1UL );
  FD_TEST( h->ctx->bam_work_cnt==0UL );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );
  fd_bam_bundle_result_t const * res = test_pack_tile_last_result( h );
  FD_TEST( res->seq_id==71U );
  FD_TEST( res->scheduler_gen==3U );
  FD_TEST( res->scheduling_error==FD_BAM_SCHED_ERR_CONTAINER_FULL );

  /* Deactivation applies the same rule to a pending BAM initializer. */
  h->ctx->crank->ib_inserted = 1;
  h->ctx->bam_prev_config_before_ib->discriminator = 3UL;
  h->ctx->crank->prev_config->discriminator           = 4UL;
  fd_memcpy( h->ctx->crank->last_sig, bam_initializer_sig, sizeof(fd_ed25519_sig_t) );
  bam_status = 0UL;
  FD_TEST( pack_tile_snapshot_bam_override( h->ctx )==0 );
  FD_TEST( test_delete_call_cnt==2UL );
  FD_TEST( !memcmp( test_delete_last_sig, bam_initializer_sig, sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( !h->ctx->crank->ib_inserted );
  FD_TEST( h->ctx->crank->prev_config->discriminator==3UL );

  test_pack_tile_harness_delete( h );
}

/* A legacy BAM transaction signed txn_sig, member batch_idx of its
   batch, as pack schedules it. */
static void
test_pack_tile_make_bam_member( fd_txn_e_t * txne,
                                void const * txn_sig,
                                uchar        batch_idx ) {
  fd_memset( txne, 0, sizeof(*txne) );
  TXN(txne->txnp)->transaction_version = FD_TXN_VLEGACY;
  TXN(txne->txnp)->signature_cnt       = 1U;
  TXN(txne->txnp)->signature_off       = 1U;
  fd_memcpy( txne->txnp->payload+1UL, txn_sig, sizeof(fd_ed25519_sig_t) );
  txne->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
  txne->bam.batch_idx    = batch_idx;
}

/* Pack scheduled the lead transaction of the batch led by sig0. */
static void
test_pack_tile_schedule_bam_lead( test_pack_tile_harness_t * h,
                                  void const *                sig0 ) {
  fd_txn_e_t lead[1];
  test_pack_tile_make_bam_member( lead, sig0, 0U );
  pack_tile_bam_scheduled( h->ctx, lead, 1UL, fd_tickcount() );
}

/* Replay executed a committable transaction signed txn_sig.  The
   signature reaches pack through during_frag, as from replay. */
static void
test_pack_tile_send_txn_executed( test_pack_tile_harness_t * h,
                                  void const *                txn_sig ) {
  static uchar frag_mem[ sizeof(fd_replay_txn_executed_t) ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  fd_replay_txn_executed_t * frag = (fd_replay_txn_executed_t *)frag_mem;
  fd_memset( frag_mem, 0, sizeof(frag_mem) );
  TXN(frag->txn)->transaction_version = FD_TXN_VLEGACY;
  TXN(frag->txn)->signature_cnt       = 1U;
  TXN(frag->txn)->signature_off       = 1U;
  fd_memcpy( frag->txn->payload+1UL, txn_sig, FD_TXN_SIGNATURE_SZ );
  frag->is_committable = 1;
  fd_wksp_t * mem = h->ctx->in[ 0 ].mem;
  h->ctx->in[ 0 ].mem  = (fd_wksp_t *)frag_mem;
  h->ctx->in_kind[ 0 ] = IN_KIND_REPLAY;
  fd_memset( h->ctx->executed_txn_sig, 0, FD_TXN_SIGNATURE_SZ );
  during_frag( h->ctx, 0UL, 0UL, REPLAY_SIG_TXN_EXECUTED, 0UL, sizeof(frag_mem), 0UL );
  FD_TEST( h->ctx->txn_committed && !memcmp( h->ctx->executed_txn_sig, txn_sig, FD_TXN_SIGNATURE_SZ ) );
  h->ctx->in[ 0 ].mem  = mem;
  after_frag( h->ctx, 0UL, 0UL, REPLAY_SIG_TXN_EXECUTED, sizeof(frag_mem), 0UL, 0UL, &h->out->stem );
}

/* Removal moves the last work item into the hole, and its signatures
   follow it in bam_sig_map.  Scheduling a lead removes its work the
   same way. */
static void
test_pack_tile_bam_work_tracking_mutations( void ) {
  test_pack_tile_harness_t h[1];
  uchar sigs[ 3 ][ sizeof(fd_ed25519_sig_t) ];
  test_pack_tile_harness_new( h );

  for( uchar i=0U; i<3U; i++ ) {
    test_pack_tile_fill_sig( sigs[ i ], (uchar)( 200U+i ) );
    FD_TEST( pack_tile_track_bam_work( h->ctx, sigs[ i ], 0L, (uint)i, 0U, 100UL, 100UL, 1U ) );
  }

  ulong work_idx = pack_tile_bam_work_find( h->ctx, sigs[ 1 ], NULL );
  FD_TEST( work_idx==1UL );
  pack_tile_bam_work_swap_remove( h->ctx, work_idx );
  FD_TEST( h->ctx->bam_work_cnt==2UL );
  FD_TEST( h->ctx->bam_work[ 0 ].seq_id==0U );
  FD_TEST( h->ctx->bam_work[ 1 ].seq_id==2U );
  FD_TEST( pack_tile_bam_work_find( h->ctx, sigs[ 1 ], NULL )==h->ctx->bam_work_cnt );
  FD_TEST( pack_tile_bam_work_find( h->ctx, sigs[ 2 ], NULL )==1UL );

  test_pack_tile_schedule_bam_lead( h, sigs[ 0 ] );
  FD_TEST( h->ctx->bam_work_cnt==1UL );
  FD_TEST( h->ctx->bam_work[ 0 ].seq_id==2U );
  FD_TEST( pack_tile_bam_work_find( h->ctx, sigs[ 0 ], NULL )==h->ctx->bam_work_cnt );
  FD_TEST( pack_tile_bam_work_find( h->ctx, sigs[ 2 ], NULL )==0UL );

  pack_tile_bam_work_swap_remove( h->ctx, 0UL );
  FD_TEST( !h->ctx->bam_work_cnt );
  FD_TEST( pack_tile_bam_work_find( h->ctx, sigs[ 2 ], NULL )==h->ctx->bam_work_cnt );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==1UL );
  FD_TEST( !test_pack_tile_result_cnt( h ) );
  test_pack_tile_harness_delete( h );
}

static void
test_pack_tile_bam_signature_prefix_collision( void ) {
  test_pack_tile_harness_t h[1];
  uchar                    sigs[ 2 ][ sizeof(fd_ed25519_sig_t) ];

  test_pack_tile_harness_new( h );
  test_pack_tile_fill_sig( sigs[ 0 ], 10U );
  fd_memcpy( sigs[ 1 ], sigs[ 0 ], sizeof(fd_ed25519_sig_t) );
  sigs[ 1 ][ sizeof(fd_ed25519_sig_t)-1UL ]++;

  FD_TEST( pack_tile_track_bam_work( h->ctx, sigs[ 0 ], 0L, 100U, 0U, 100UL, 100UL, 1U ) );
  FD_TEST( pack_tile_track_bam_work( h->ctx, sigs[ 1 ], 0L, 101U, 0U, 100UL, 100UL, 1U ) );

  ulong work_idx = pack_tile_bam_work_find( h->ctx, sigs[ 1 ], NULL );
  FD_TEST( work_idx<h->ctx->bam_work_cnt );
  FD_TEST( h->ctx->bam_work[ work_idx ].seq_id==101U );

  uchar matched_idx = UCHAR_MAX;
  work_idx = pack_tile_bam_work_find( h->ctx, sigs[ 1 ], &matched_idx );
  FD_TEST( work_idx<h->ctx->bam_work_cnt );
  FD_TEST( h->ctx->bam_work[ work_idx ].seq_id==101U );
  FD_TEST( matched_idx==0U );

  pack_tile_retire_all_pending_bam_work_by_sig( h->ctx, sigs[ 0 ] );
  FD_TEST( h->ctx->bam_work_cnt==1UL );
  FD_TEST( h->ctx->bam_work[ 0 ].seq_id==101U );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );
  fd_bam_bundle_result_t const * res = test_pack_tile_assert_last_result( h, 100U, 100UL, 1U, FD_BAM_SCHED_ERR_NONE, 1U );
  FD_TEST( res->transaction_err[ 0 ]==FD_BAM_PB_TRANSACTION_ERROR_REASON_ALREADY_PROCESSED );

  test_pack_tile_harness_delete( h );
}

/* Signatures sharing a prefix must spread across chains under the map's
   startup seed, keep lookup chains flat, survive work moves, and still
   resolve true hash collisions by full 64-byte comparison. */
static void
test_pack_tile_bam_signature_prefix_spread( void ) {
  ulong const work_cnt  = 1024UL;
  ulong const ele_cnt   = work_cnt*FD_PACK_MAX_TXN_PER_BUNDLE;
  ulong const chain_cnt = pack_tile_bam_sig_map_chain_cnt( work_cnt );
  ulong const map_sz    = fd_ulong_align_up( pack_bam_sig_map_footprint( chain_cnt ), pack_bam_sig_map_align() );

  fd_pack_ctx_t *      ctx      = aligned_alloc( alignof(fd_pack_ctx_t), fd_ulong_align_up( sizeof(fd_pack_ctx_t), alignof(fd_pack_ctx_t) ) );
  pack_bam_work_t *    work     = aligned_alloc( alignof(pack_bam_work_t), fd_ulong_align_up( work_cnt*sizeof(pack_bam_work_t), alignof(pack_bam_work_t) ) );
  pack_bam_sig_ele_t * sig_pool = aligned_alloc( alignof(pack_bam_sig_ele_t), fd_ulong_align_up( ele_cnt*sizeof(pack_bam_sig_ele_t), alignof(pack_bam_sig_ele_t) ) );
  void *               map_mem  = aligned_alloc( pack_bam_sig_map_align(), map_sz );
  FD_TEST( ctx && work && sig_pool && map_mem );

  fd_memset( ctx, 0, sizeof(*ctx) );
  ctx->bam_work     = work;
  ctx->bam_work_max = work_cnt;
  ctx->bam_sig_pool = sig_pool;
  ctx->bam_sig_map  = pack_bam_sig_map_join( pack_bam_sig_map_new( map_mem, chain_cnt, 0x123456789abcdef0UL ) );
  FD_TEST( ctx->bam_sig_map );

  uchar sig[ sizeof(fd_ed25519_sig_t) ];
  fd_memset( sig, 0x5a, sizeof(sig) );
  for( ulong i=0UL; i<work_cnt; i++ ) {
    FD_STORE( ulong, sig+56UL, i );
    FD_TEST( pack_tile_append_bam_work( ctx, sig, 0L, (uint)i, 0U, 100UL, 100UL, 1U ) );
  }
  FD_TEST( !pack_bam_sig_map_verify( ctx->bam_sig_map, ele_cnt, ctx->bam_sig_pool ) );

  ulong visited = 0UL, non_empty_chains = 0UL, max_chain_len = 0UL;
  for( ulong i=0UL; i<work_cnt; i++ ) {
    ulong head = i*FD_PACK_MAX_TXN_PER_BUNDLE;
    if( sig_pool[ head ].prev!=UINT_MAX ) continue;
    non_empty_chains++;
    ulong len = 0UL;
    for( uint cur=(uint)head; cur!=UINT_MAX; cur=sig_pool[ cur ].next ) len++;
    visited += len;
    if( len>max_chain_len ) max_chain_len = len;
  }
  FD_TEST( visited==work_cnt );
  FD_TEST( non_empty_chains>=work_cnt/2UL );
  FD_TEST( max_chain_len<=8UL );

  for( ulong i=0UL; i<work_cnt; i++ ) {
    FD_STORE( ulong, sig+56UL, i );
    FD_TEST( pack_tile_bam_work_find( ctx, sig, NULL )==i );
    ulong key = pack_tile_bam_sig_key( ctx, sig );
    ulong ele = pack_bam_sig_map_idx_query_const( ctx->bam_sig_map, &key, PACK_BAM_SIG_MAP_NULL, sig_pool );
    FD_TEST( ele==i*FD_PACK_MAX_TXN_PER_BUNDLE );
    FD_TEST( pack_bam_sig_map_idx_next_const( ele, PACK_BAM_SIG_MAP_NULL, sig_pool )==PACK_BAM_SIG_MAP_NULL );
  }

  /* Swap-remove moves the last item into slot 0 and keeps its key. */
  ulong moved_key = sig_pool[ (work_cnt-1UL)*FD_PACK_MAX_TXN_PER_BUNDLE ].key;
  pack_tile_bam_work_swap_remove( ctx, 0UL );
  FD_TEST( !pack_bam_sig_map_verify( ctx->bam_sig_map, ele_cnt, ctx->bam_sig_pool ) );
  FD_STORE( ulong, sig+56UL, 0UL );
  FD_TEST( pack_tile_bam_work_find( ctx, sig, NULL )==ctx->bam_work_cnt );
  FD_STORE( ulong, sig+56UL, work_cnt-1UL );
  FD_TEST( pack_tile_bam_work_find( ctx, sig, NULL )==0UL );
  FD_TEST( sig_pool[ 0 ].key==moved_key );

  /* Forced 64-bit hash collision still resolves via full 64-byte memcmp. */
  ulong ele0 = 0UL;
  ulong ele1 = FD_PACK_MAX_TXN_PER_BUNDLE;
  pack_bam_sig_map_idx_remove_fast( ctx->bam_sig_map, ele0, sig_pool );
  sig_pool[ ele0 ].key = sig_pool[ ele1 ].key;
  pack_bam_sig_map_idx_insert( ctx->bam_sig_map, ele0, sig_pool );
  FD_STORE( ulong, sig+56UL, 1UL );
  FD_TEST( pack_tile_bam_work_find( ctx, sig, NULL )==1UL );

  /* Every byte of the 64-byte signature contributes to the key. */
  ulong base_key = pack_tile_bam_sig_key( ctx, sig );
  for( ulong off=0UL; off<sizeof(sig); off++ ) {
    sig[ off ] ^= 1U;
    FD_TEST( pack_tile_bam_sig_key( ctx, sig )!=base_key );
    sig[ off ] ^= 1U;
  }

  /* Changing the startup seed changes the mapped keys for the same prefix. */
  pack_bam_sig_map_delete( pack_bam_sig_map_leave( ctx->bam_sig_map ) );
  ctx->bam_sig_map = pack_bam_sig_map_join( pack_bam_sig_map_new( map_mem, chain_cnt, 0xfedcba9876543210UL ) );
  FD_TEST( ctx->bam_sig_map );
  FD_TEST( pack_tile_bam_sig_key( ctx, sig )!=base_key );

  /* Non-leading copies of Y ([Y,w] + many [z_i,Y]) are keyed apart from
     Y's leading entry so leading-only lookups stay O(1) while any-position
     lookups still find both leading and member entries. */
  ctx->bam_work_cnt = 0UL;
  uchar y_sig[ sizeof(fd_ed25519_sig_t) ];
  uchar pair_sigs[ 2 ][ sizeof(fd_ed25519_sig_t) ];
  test_pack_tile_fill_sig( y_sig, 0x5AU );
  fd_memcpy( pair_sigs[ 0 ], y_sig, sizeof(y_sig) );
  test_pack_tile_fill_sig( pair_sigs[ 1 ], 0xA5U );
  FD_TEST( pack_tile_track_bam_work( ctx, pair_sigs, 0L, 1U, 0U, 100UL, 100UL, 2U ) );
  for( ulong i=1UL; i<64UL; i++ ) {
    test_pack_tile_fill_sig( pair_sigs[ 0 ], (uchar)( 0x60U + (i & 0x3FU) ) );
    FD_STORE( ulong, pair_sigs[ 0 ]+56UL, i );
    fd_memcpy( pair_sigs[ 1 ], y_sig, sizeof(y_sig) );
    FD_TEST( pack_tile_track_bam_work( ctx, pair_sigs, 0L, (uint)(i+1UL), 0U, 100UL, 100UL, 2U ) );
  }
  ulong y_lead_key = pack_tile_bam_sig_key( ctx, y_sig );
  ulong y_lead_ele = pack_bam_sig_map_idx_query_const( ctx->bam_sig_map, &y_lead_key, PACK_BAM_SIG_MAP_NULL, sig_pool );
  FD_TEST( y_lead_ele==0UL );
  FD_TEST( pack_bam_sig_map_idx_next_const( y_lead_ele, PACK_BAM_SIG_MAP_NULL, sig_pool )==PACK_BAM_SIG_MAP_NULL );
  FD_TEST( pack_tile_bam_work_find( ctx, y_sig, NULL )==0UL );
  uchar matched_idx = UCHAR_MAX;
  FD_TEST( pack_tile_bam_work_find( ctx, y_sig, &matched_idx )==0UL && matched_idx==0U );
  pack_tile_bam_work_swap_remove( ctx, 0UL );
  FD_TEST( pack_tile_bam_work_find( ctx, y_sig, NULL )==ctx->bam_work_cnt );
  matched_idx = UCHAR_MAX;
  FD_TEST( pack_tile_bam_work_find( ctx, y_sig, &matched_idx )<ctx->bam_work_cnt && matched_idx==1U );

  free( map_mem );
  free( sig_pool );
  free( work );
  free( ctx );
}

/* The three results published from out seq first_seq, one per
   [_,X] batch first_seq_id+i, in any order. */
static void
test_pack_tile_assert_pending_duplicate_results( test_pack_tile_harness_t * h,
                                                 ulong                      first_seq,
                                                 uint                       first_seq_id,
                                                 ulong                      slot ) {
  uchar seen[ 3 ] = { 0U };
  FD_TEST( test_pack_tile_result_cnt( h )==first_seq+3UL );
  for( ulong i=0UL; i<3UL; i++ ) {
    fd_bam_bundle_result_t const * res = test_pack_tile_result( h, first_seq+i );
    uint seq_id = res->seq_id;
    FD_TEST( seq_id>=first_seq_id && seq_id<first_seq_id+3U );
    uchar seq_idx = (uchar)( seq_id-first_seq_id );
    FD_TEST( !seen[ seq_idx ] );
    seen[ seq_idx ] = 1U;

    test_pack_tile_assert_result( res, seq_id, slot, 2U, FD_BAM_SCHED_ERR_NONE, 2U );
    FD_TEST( res->transaction_err[ 0 ]==FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED );
    FD_TEST( res->transaction_err[ 1 ]==FD_BAM_PB_TRANSACTION_ERROR_REASON_ALREADY_PROCESSED );
    FD_TEST( res->sanitize_success[ 0 ] && res->sanitize_success[ 1 ] );
  }
}

/* Pack schedules a batch as one microblock.  Its lead retires the work
   at once and is counted SCHEDULED once; later members do not.  Every
   member signature leaves bam_sig_map, so execution feedback for any
   member finds nothing and publishes no second result. */
static void
test_pack_tile_bam_scheduling_retires_work( void ) {
  for( uchar txn_cnt=1U; txn_cnt<=3U; txn_cnt++ ) {
    test_pack_tile_harness_t h[1];
    uchar                    sigs[ FD_PACK_MAX_TXN_PER_BUNDLE ][ sizeof(fd_ed25519_sig_t) ];
    uchar                    other_sig[ sizeof(fd_ed25519_sig_t) ];
    fd_txn_e_t               microblock[ 3 ];

    test_pack_tile_harness_new( h );
    for( uchar i=0U; i<txn_cnt; i++ ) test_pack_tile_fill_sig( sigs[ i ], (uchar)( 10U*txn_cnt + i + 1U ) );
    test_pack_tile_fill_sig( other_sig, 200U );
    FD_TEST( pack_tile_track_bam_work( h->ctx, other_sig, 0L, 99U, 0U, 100UL, 100UL, 1U ) );
    FD_TEST( pack_tile_track_bam_work( h->ctx, sigs, 0L, (uint)txn_cnt, 0U, 100UL, 100UL, txn_cnt ) );
    for( uchar i=0U; i<txn_cnt; i++ ) test_pack_tile_make_bam_member( microblock+i, sigs[ i ], i );

    /* Only the lead retires the batch */
    if( FD_LIKELY( txn_cnt>1U ) ) pack_tile_bam_scheduled( h->ctx, microblock+1, (ulong)txn_cnt-1UL, fd_tickcount() );
    FD_TEST( h->ctx->bam_work_cnt==2UL );
    FD_TEST( !h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ] );

    pack_tile_bam_scheduled( h->ctx, microblock, txn_cnt, fd_tickcount() );
    FD_TEST( h->ctx->bam_work_cnt==1UL );
    FD_TEST( h->ctx->bam_work[ 0 ].seq_id==99U );
    for( uchar i=0U; i<txn_cnt; i++ ) {
      uchar matched_idx = UCHAR_MAX;
      FD_TEST( pack_tile_bam_work_find( h->ctx, sigs[ i ], &matched_idx )==h->ctx->bam_work_cnt );
      FD_TEST( matched_idx==UCHAR_MAX );
    }
    FD_TEST( pack_tile_bam_work_find( h->ctx, other_sig, NULL )==0UL );
    FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==1UL );
    FD_TEST( h->ctx->bam_work_first_outcome_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_FIRST_RESULT_V_SCHEDULED_IDX ]==1UL );

    /* A rescheduled lead finds no work and counts nothing */
    pack_tile_bam_scheduled( h->ctx, microblock, txn_cnt, fd_tickcount() );
    FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==1UL );

    for( uchar i=0U; i<txn_cnt; i++ ) test_pack_tile_send_txn_executed( h, sigs[ i ] );
    FD_TEST( test_delete_call_cnt==(ulong)txn_cnt );
    FD_TEST( h->ctx->bam_work_cnt==1UL );
    FD_TEST( !test_pack_tile_result_cnt( h ) );
    test_pack_tile_harness_delete( h );
  }
}

static ulong
test_pack_tile_prepare_resolv_frag( test_pack_tile_harness_t * h,
                                    uchar *                    resolved_buf,
                                    uchar const *              payload,
                                    ulong                      payload_sz,
                                    uchar                      source_tpu,
                                    ulong                      slot ) {
  fd_memset( resolved_buf, 0, FD_TPU_RESOLVED_MTU );

  fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
  txnm->reference_block_height = slot;
  txnm->payload_sz     = (ushort)payload_sz;
  txnm->source_tpu     = source_tpu;
  fd_memcpy( fd_txn_m_payload( txnm ), payload, payload_sz );

  fd_txn_t * txn      = fd_txn_m_txn_t( txnm );
  ulong      txn_t_sz = fd_txn_parse( fd_txn_m_payload( txnm ), payload_sz, txn, NULL );
  FD_TEST( txn_t_sz );
  txnm->txn_t_sz = (ushort)txn_t_sz;

  ulong sz = fd_txn_m_realized_footprint( txnm, 1, 1 );
  h->ctx->in_kind[ 0 ]   = IN_KIND_RESOLV;
  h->ctx->in[ 0 ].mem    = (fd_wksp_t *)resolved_buf;
  h->ctx->in[ 0 ].chunk0 = 0UL;
  h->ctx->in[ 0 ].wmark  = (sz + FD_CHUNK_SZ - 1UL) >> FD_CHUNK_LG_SZ;
  h->ctx->leader_slot    = slot;
  return sz;
}

static void
test_pack_tile_preserves_first_seen_and_stamps_pack_arrival( void ) {
  test_pack_tile_harness_t h[1];
  uchar                    resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

  test_pack_tile_harness_new( h );
  ulong sz = test_pack_tile_prepare_resolv_frag( h,
                                                 resolved_buf,
                                                 test_pack_tile_non_vote,
                                                 test_pack_tile_non_vote_sz,
                                                 FD_TXN_M_TPU_SOURCE_QUIC,
                                                 100UL );
  fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
  txnm->first_seen_nanos = 123L;

  long before_arrival = fd_clock_tile_now( h->ctx->clock );
  during_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
  long after_arrival = fd_clock_tile_now( h->ctx->clock );

  FD_TEST( h->ctx->cur_spot );
  FD_TEST( h->ctx->cur_spot->txnp->first_seen_nanos==123L );
  FD_TEST( h->ctx->cur_spot->txnp->scheduler_arrival_time_nanos>=before_arrival );
  FD_TEST( h->ctx->cur_spot->txnp->scheduler_arrival_time_nanos<=after_arrival );

  test_pack_tile_harness_delete( h );
}

/* Prepares a BAM batch member with payload in resolved_buf and returns
   its size. */
static ulong
test_pack_tile_prepare_bam_resolv_frag( test_pack_tile_harness_t * h,
                                        uchar *                    resolved_buf,
                                        uchar const *              payload,
                                        ulong                      payload_sz,
                                        uint                       seq_id,
                                        ushort                     scheduler_gen,
                                        ushort                     ownership_gen,
                                        ulong                      max_schedule_slot,
                                        uchar                      batch_idx,
                                        uchar                      txn_cnt,
                                        _Bool                      revert_on_error,
                                        ulong                      blockhash_height,
                                        uchar                      signature_seed ) {
  ulong sz = test_pack_tile_prepare_resolv_frag( h,
                                                 resolved_buf,
                                                 payload,
                                                 payload_sz,
                                                 FD_TXN_M_TPU_SOURCE_BAM,
                                                 blockhash_height );
  fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
  txnm->bam.max_schedule_slot = max_schedule_slot;
  txnm->bam.seq_id            = seq_id;
  txnm->bam.scheduler_gen      = scheduler_gen;
  txnm->bam.ownership_gen      = ownership_gen;
  txnm->bam.txn_cnt            = txn_cnt;
  txnm->bam.batch_idx          = batch_idx;
  txnm->bam.revert_on_error    = revert_on_error;
  txnm->block_engine.bundle_id = fd_ulong_if( revert_on_error, (ulong)seq_id+1UL, 0UL );
  txnm->block_engine.bundle_txn_cnt = fd_ulong_if( revert_on_error && !batch_idx, (ulong)txn_cnt, 0UL );
  test_pack_tile_fill_sig( fd_txn_m_payload( txnm )+1UL, signature_seed );
  return sz;
}

static void
test_pack_tile_send_bam_resolv_frag( test_pack_tile_harness_t * h,
                                     uint                       seq_id,
                                     ushort                     scheduler_gen,
                                     ushort                     ownership_gen,
                                     ulong                      max_schedule_slot,
                                     uchar                      batch_idx,
                                     uchar                      txn_cnt,
                                     _Bool                      revert_on_error,
                                     ulong                      blockhash_height,
                                     uchar                      signature_seed ) {
  uchar resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong sz = test_pack_tile_prepare_bam_resolv_frag( h, resolved_buf, test_pack_tile_non_vote, test_pack_tile_non_vote_sz,
                                                     seq_id, scheduler_gen, ownership_gen,
                                                     max_schedule_slot, batch_idx, txn_cnt, revert_on_error,
                                                     blockhash_height, signature_seed );
  during_frag( h->ctx, 0UL, 0UL, blockhash_height, 0UL, sz, 0UL );
  after_frag( h->ctx, 0UL, 0UL, blockhash_height, sz, 0UL, 0UL, &h->out->stem );
}

/* An ownership generation change evicts only pending work.  Dispatched
   work is already untracked, so the barrier neither deletes it nor
   publishes a pack result for it. */
static void
test_pack_tile_bam_ownership_generation_retirement_barrier( void ) {
  test_pack_tile_harness_t h[1];
  test_pack_tile_harness_new( h );

  ulong generation = 7UL<<1;
  h->ctx->bam_gen_fseq = &generation;
  h->ctx->bam_ownership_gen = 7U;

  fd_ed25519_sig_t pending_old_sig[1];
  fd_ed25519_sig_t scheduled_old_sig[1];
  test_pack_tile_fill_sig( *pending_old_sig,   10U );
  test_pack_tile_fill_sig( *scheduled_old_sig, 20U );

  FD_TEST( pack_tile_track_bam_work( h->ctx, pending_old_sig,   0L, 10U, 7U, ULONG_MAX, 100UL, 1U ) );
  FD_TEST( pack_tile_track_bam_work( h->ctx, scheduled_old_sig, 0L, 11U, 7U, ULONG_MAX, 100UL, 1U ) );
  test_pack_tile_schedule_bam_lead( h, scheduled_old_sig );
  FD_TEST( h->ctx->bam_work_cnt==1UL );
  /* A batch of the old generation is still assembling. */
  fd_txn_e_t partial[1];
  fd_memset( partial, 0, sizeof(partial) );
  h->ctx->current_bundle->id                = 13UL;
  h->ctx->current_bundle->txn_cnt           = 2UL;
  h->ctx->current_bundle->txn_received      = 1UL;
  h->ctx->current_bundle->_txn[ 0 ]         = partial;
  h->ctx->current_bundle->bundle            = h->ctx->current_bundle->_txn;
  h->ctx->current_bundle_bam->ownership_gen = 7U;
  h->ctx->current_bundle_bam->is_bam        = 1;

  generation = (8UL<<1) | 1UL;
  /* Only before_credit runs while a reliable output is backpressured.
     It also saves the stem results are published on. */
  h->ctx->bam_stem = NULL;
  ulong evicted_before = FD_MCNT_GET( PACK, TXN_EVICTED );
  int busy = 0;
  before_credit( h->ctx, &h->out->stem, &busy );

  FD_TEST( h->ctx->bam_stem==&h->out->stem );
  FD_TEST( generation==(8UL<<1) );
  FD_TEST( h->ctx->bam_ownership_gen==8U );
  FD_TEST( h->ctx->bam_work_cnt==0UL );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, pending_old_sig )==h->ctx->bam_work_cnt );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, scheduled_old_sig )==h->ctx->bam_work_cnt );
  /* Only the pending work is deleted from pack, and neither gets a pack
     result: the BAM tile forgets the old generation's work, and
     execution answers dispatched work. */
  test_pack_tile_assert_deleted_sig( pending_old_sig );
  FD_TEST( FD_MCNT_GET( PACK, TXN_EVICTED )==evicted_before+1UL );
  FD_TEST( !test_pack_tile_result_cnt( h ) );
  /* The partial batch is cancelled as silently. */
  FD_TEST( test_bundle_cancel_call_cnt==1UL && test_bundle_cancel_last_txn_cnt==2UL );
  FD_TEST( !h->ctx->current_bundle->bundle && !h->ctx->current_bundle->txn_received );
  FD_TEST( !h->ctx->current_bundle_bam->is_bam );
  test_pack_tile_send_txn_executed( h, scheduled_old_sig );
  FD_TEST( !test_pack_tile_result_cnt( h ) );

  /* An old fragment that was already upstream when pack acknowledged
     the barrier cannot recreate retired work. */
  test_pack_tile_send_bam_resolv_frag( h, 13U, 7U, 7U, ULONG_MAX, 0U, 1U, 0, 100UL, 40U );
  FD_TEST( h->ctx->bam_work_cnt==0UL );
  FD_TEST( test_insert_fini_call_cnt==0UL );
  FD_TEST( !test_pack_tile_result_cnt( h ) );

  test_pack_tile_harness_delete( h );
}

/* While BAM controls the TPU, every normal TPU transaction is dropped,
   votes included. */
static void
test_pack_tile_bam_override_drops_normal_ingress( void ) {
  test_pack_tile_harness_t h[1];
  uchar                    resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong                    bam_status_fseq = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;

  test_pack_tile_harness_new( h );

  struct {
    uchar const * payload;
    ulong         payload_sz;
    uchar         source_tpu;
    int           is_vote;
  } cases[] = {
    { test_pack_tile_non_vote,    test_pack_tile_non_vote_sz,    FD_TXN_M_TPU_SOURCE_UDP,  0 },
    { test_pack_tile_sample_vote, test_pack_tile_sample_vote_sz, FD_TXN_M_TPU_SOURCE_UDP,  1 },
    { test_pack_tile_non_vote,    test_pack_tile_non_vote_sz,    FD_TXN_M_TPU_SOURCE_QUIC, 0 },
    { test_pack_tile_sample_vote, test_pack_tile_sample_vote_sz, FD_TXN_M_TPU_SOURCE_QUIC, 1 },
  };

  for( ulong i=0UL; i<sizeof(cases)/sizeof(cases[0]); i++ ) {
    ulong sz = test_pack_tile_prepare_resolv_frag( h, resolved_buf, cases[ i ].payload, cases[ i ].payload_sz, cases[ i ].source_tpu, 100UL );

    fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
    fd_txn_t *   txn  = fd_txn_m_txn_t( txnm );
    FD_TEST( fd_bam_txn_is_simple_vote( txn, fd_txn_m_payload( txnm ) )==cases[ i ].is_vote );

    h->ctx->bam_status_fseq            = &bam_status_fseq;
    h->ctx->current_bundle->bundle     = NULL;
    h->ctx->current_bundle_bam->is_bam = 0;

    during_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
    after_frag( h->ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &h->out->stem );

    FD_TEST( test_insert_txn_init_call_cnt == 0UL );
    FD_TEST( test_insert_txn_fini_call_cnt == 0UL );
    FD_TEST( h->ctx->cur_spot == NULL );
  }

  test_pack_tile_harness_delete( h );
}

/* The mode is read once per TPU frag, in during_frag.  A frag read
   before activation is kept, like one that arrived just before it. */
static void
test_pack_tile_bam_override_edge_mid_frag_keeps_txn( void ) {
  struct {
    uchar const * payload;
    ulong         payload_sz;
    int           is_vote;
  } cases[] = {
    { test_pack_tile_non_vote,    test_pack_tile_non_vote_sz,    0 },
    { test_pack_tile_sample_vote, test_pack_tile_sample_vote_sz, 1 },
  };

  for( ulong i=0UL; i<sizeof(cases)/sizeof(cases[0]); i++ ) {
    test_pack_tile_harness_t h[1];
    uchar                    resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
    ulong                    bam_status_fseq = 0UL;

    test_pack_tile_harness_new( h );
    ulong sz = test_pack_tile_prepare_resolv_frag( h, resolved_buf, cases[ i ].payload, cases[ i ].payload_sz, FD_TXN_M_TPU_SOURCE_QUIC, 100UL );
    h->ctx->bam_status_fseq = &bam_status_fseq;

    during_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
    FD_TEST( test_insert_txn_init_call_cnt == 1UL );
    FD_TEST( h->ctx->cur_spot );

    bam_status_fseq = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
    after_frag( h->ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &h->out->stem );

    FD_TEST( test_insert_txn_fini_call_cnt == 1UL );
    FD_TEST( test_insert_txn_cancel_call_cnt == 0UL );
    FD_TEST( h->ctx->cur_spot == NULL );

    test_pack_tile_harness_delete( h );
  }
}

/* A new Block Engine bundle cancels the partial one.  With the BAM
   override it is dropped.  Without, it takes upstream's path, which
   also counts this member partial as it lost its head (txn_cnt 0). */
static void
test_pack_tile_bam_override_drops_block_engine_bundles( int override ) {
  test_pack_tile_harness_t h[1];
  uchar                    resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong                    bam_status_fseq = override ? FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE : 0UL;

  test_pack_tile_harness_new( h );
  ulong sz = test_pack_tile_prepare_resolv_frag( h, resolved_buf, test_pack_tile_non_vote, test_pack_tile_non_vote_sz, FD_TXN_M_TPU_SOURCE_BUNDLE, 100UL );

  fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
  txnm->block_engine.bundle_id      = 44UL;
  txnm->block_engine.bundle_txn_cnt = override ? 2UL : 0UL;

  h->ctx->bam_status_fseq = &bam_status_fseq;
  ulong partial_cnt = FD_MCNT_GET( PACK, TXN_DROPPED_PARTIAL_BUNDLE );

  h->ctx->current_bundle->id           = 43UL;
  h->ctx->current_bundle->txn_cnt      = 3UL;
  h->ctx->current_bundle->txn_received = 1UL;
  h->ctx->current_bundle->bundle       = h->ctx->current_bundle->_txn;
  h->ctx->current_bundle_bam->is_bam   = 0;

  during_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
  after_frag( h->ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &h->out->stem );

  FD_TEST( h->ctx->is_bundle == ( override ? PACK_TILE_BUNDLE_KIND_NONE : PACK_TILE_BUNDLE_KIND_BLOCK_ENGINE ) );
  FD_TEST( h->ctx->current_bundle->bundle == NULL );
  FD_TEST( h->ctx->current_bundle->id == ( override ? 43UL : 0UL ) );
  FD_TEST( test_bundle_cancel_call_cnt == 1UL );
  FD_TEST( test_bundle_cancel_last_txn_cnt == 3UL );
  FD_TEST( test_insert_fini_call_cnt == 0UL );
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_PARTIAL_BUNDLE ) == partial_cnt+2UL-(ulong)override );

  test_pack_tile_harness_delete( h );
}

/* An override edge can cancel a Block Engine bundle between members,
   leaving its id with no storage.  A member of that id arriving after
   the edge reopens assembly instead of writing through no storage. */
static void
test_pack_tile_bam_block_engine_bundle_reopens_after_cancel( void ) {
  test_pack_tile_harness_t h[1];
  uchar                    resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong                    bam_status_fseq = 0UL;
  fd_rng_t                 pack_rng[1];

  test_pack_tile_harness_new( h );
  void * pack_mem = test_pack_tile_bam_attach_real_pack( h, pack_rng, 8UL );
  test_cancel_use_real_pack = 1;
  ulong sz = test_pack_tile_prepare_resolv_frag( h, resolved_buf, test_pack_tile_non_vote, test_pack_tile_non_vote_sz, FD_TXN_M_TPU_SOURCE_BUNDLE, 100UL );

  fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
  txnm->block_engine.bundle_id      = 44UL;
  txnm->block_engine.bundle_txn_cnt = 2UL;

  h->ctx->bam_status_fseq              = &bam_status_fseq;
  h->ctx->current_bundle->id           = 44UL;
  h->ctx->current_bundle->txn_cnt      = 2UL;
  h->ctx->current_bundle->txn_received = 1UL;
  h->ctx->current_bundle->bundle       = NULL;
  h->ctx->current_bundle_bam->is_bam   = 0;

  during_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );

  FD_TEST( h->ctx->current_bundle->bundle );
  FD_TEST( !h->ctx->current_bundle->txn_received );
  FD_TEST( h->ctx->cur_spot==h->ctx->current_bundle->bundle[ 0 ] );
  FD_TEST( test_bundle_cancel_call_cnt==0UL );

  fd_pack_insert_bundle_cancel( h->ctx->pack, h->ctx->current_bundle->bundle, 2UL );
  h->ctx->current_bundle->bundle = NULL;
  h->ctx->cur_spot               = NULL;
  test_pack_tile_harness_delete( h );
  free( pack_mem );
}

/* Without a BAM tile, upstream's Block Engine assembly is unchanged: the
   canceled partial keeps its pointer when a head with no members returns
   early, and the next head's cancel of no members is harmless. */
static void
test_pack_tile_non_bam_block_engine_bundle_as_upstream( void ) {
  test_pack_tile_harness_t h[1];
  uchar                    resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

  test_pack_tile_harness_new( h );
  ulong sz = test_pack_tile_prepare_resolv_frag( h, resolved_buf, test_pack_tile_non_vote, test_pack_tile_non_vote_sz, FD_TXN_M_TPU_SOURCE_BUNDLE, 100UL );

  fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
  txnm->block_engine.bundle_id      = 44UL;
  txnm->block_engine.bundle_txn_cnt = 0UL;

  ulong bam_work_max = h->ctx->bam_work_max;
  h->ctx->bam_work_max = 0UL;
  ulong partial_cnt = FD_MCNT_GET( PACK, TXN_DROPPED_PARTIAL_BUNDLE );

  h->ctx->current_bundle->id           = 43UL;
  h->ctx->current_bundle->txn_cnt      = 3UL;
  h->ctx->current_bundle->txn_received = 1UL;
  h->ctx->current_bundle->bundle       = h->ctx->current_bundle->_txn;

  during_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );

  FD_TEST( h->ctx->current_bundle->bundle == h->ctx->current_bundle->_txn );
  FD_TEST( h->ctx->current_bundle->id == 0UL );
  FD_TEST( test_bundle_cancel_call_cnt == 1UL );
  FD_TEST( test_bundle_cancel_last_txn_cnt == 3UL );
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_PARTIAL_BUNDLE ) == partial_cnt+2UL );

  txnm->block_engine.bundle_id = 45UL;
  during_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
  FD_TEST( test_bundle_cancel_call_cnt == 2UL );
  FD_TEST( test_bundle_cancel_last_txn_cnt == 0UL );
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_PARTIAL_BUNDLE ) == partial_cnt+3UL );

  /* remove_ib leaves the optimistic crank config as upstream does */
  h->ctx->bam_status_fseq                          = NULL;
  h->ctx->crank->enabled                           = 1;
  h->ctx->crank->ib_inserted                       = 1;
  h->ctx->bam_prev_config_before_ib->discriminator = 1UL;
  h->ctx->crank->prev_config->discriminator        = 2UL;
  remove_ib( h->ctx );
  FD_TEST( !h->ctx->crank->ib_inserted );
  FD_TEST( h->ctx->crank->prev_config->discriminator==2UL );

  h->ctx->bam_work_max = bam_work_max;
  h->ctx->current_bundle->bundle = NULL;
  test_pack_tile_harness_delete( h );
}

static void
test_pack_tile_bam_override_after_frag_cancels_block_engine_bundle( void ) {
  test_pack_tile_harness_t h[1];
  fd_txn_e_t               staged_txns[ 2 ];
  ulong                    bam_status_fseq = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;

  test_pack_tile_harness_new( h );
  fd_memset( staged_txns, 0, sizeof(staged_txns) );

  h->ctx->in_kind[ 0 ]           = IN_KIND_RESOLV;
  h->ctx->bam_status_fseq        = &bam_status_fseq;
  h->ctx->is_bundle              = PACK_TILE_BUNDLE_KIND_BLOCK_ENGINE;
  h->ctx->current_bundle->id     = 55UL;
  h->ctx->current_bundle->txn_cnt      = 2UL;
  h->ctx->current_bundle->txn_received = 1UL;
  h->ctx->current_bundle->_txn[ 0 ]    = &staged_txns[ 0 ];
  h->ctx->current_bundle->_txn[ 1 ]    = &staged_txns[ 1 ];
  h->ctx->current_bundle->bundle       = h->ctx->current_bundle->_txn;
  h->ctx->current_bundle_bam->is_bam   = 0;
  h->ctx->cur_spot = &staged_txns[ 1 ];

  after_frag( h->ctx, 0UL, 0UL, 100UL, 0UL, 0UL, 0UL, &h->out->stem );

  FD_TEST( h->ctx->is_bundle == PACK_TILE_BUNDLE_KIND_NONE );
  FD_TEST( h->ctx->current_bundle->bundle == NULL );
  FD_TEST( h->ctx->current_bundle->txn_received == 0UL );
  FD_TEST( h->ctx->cur_spot == NULL );
  FD_TEST( test_bundle_cancel_call_cnt == 1UL );
  FD_TEST( test_bundle_cancel_last_txn_cnt == 2UL );
  FD_TEST( test_insert_fini_call_cnt == 0UL );

  test_pack_tile_harness_delete( h );
}

static void
test_pack_tile_complete_bam_bundle( test_pack_tile_harness_t * h,
                                    fd_txn_e_t * const *       txns,
                                    uchar                      txn_cnt,
                                    uint                       seq_id,
                                    ulong                      max_schedule_slot,
                                    ulong                      min_blockhash_height ) {
  FD_TEST( txn_cnt );
  h->ctx->in_kind[ 0 ]                         = IN_KIND_RESOLV;
  h->ctx->is_bundle                            = PACK_TILE_BUNDLE_KIND_BAM;
  h->ctx->current_bundle->id                   = (ulong)seq_id + 1UL;
  h->ctx->current_bundle->txn_cnt              = txn_cnt;
  h->ctx->current_bundle->txn_received         = (ulong)txn_cnt - 1UL;
  h->ctx->current_bundle->min_blockhash_height   = min_blockhash_height;
  h->ctx->current_bundle->bundle               = h->ctx->current_bundle->_txn;
  h->ctx->current_bundle_bam->max_schedule_slot = max_schedule_slot;
  h->ctx->current_bundle_bam->is_bam            = 1;

  for( uchar i=0U; i<txn_cnt; i++ ) {
    /* Several bookkeeping-only tests synthesize the payload/signature without
       running the parser.  Production pack only receives parsed txns, so give
       those synthetic legacy records the parsed signature offset explicitly. */
    if( FD_UNLIKELY( !TXN(txns[ i ]->txnp)->signature_cnt ) ) {
      TXN(txns[ i ]->txnp)->transaction_version = FD_TXN_VLEGACY;
      TXN(txns[ i ]->txnp)->signature_cnt       = 1U;
      TXN(txns[ i ]->txnp)->signature_off       = 1U;
    }
    txns[ i ]->bam.seq_id        = seq_id;
    txns[ i ]->bam.scheduler_gen = h->ctx->current_bundle_bam->scheduler_gen;
    txns[ i ]->bam.batch_idx     = i;
    txns[ i ]->txnp->source_tpu        = FD_TXN_M_TPU_SOURCE_BAM;
    h->ctx->current_bundle->_txn[ i ] = txns[ i ];
  }
  h->ctx->cur_spot = txns[ txn_cnt-1U ];

  after_frag( h->ctx, 0UL, 0UL, min_blockhash_height, 0UL, 0UL, 0UL, &h->out->stem );
}

/* Completes a BAM bundle in the attached real pack whose member i is a
   copy of txnp signed sigs[ i ]. */
static void
test_pack_tile_complete_real_bam_bundle( test_pack_tile_harness_t * h,
                                         fd_txn_p_t const *         txnp,
                                         uchar const * const *      sigs,
                                         uchar                      txn_cnt,
                                         uint                       seq_id,
                                         ulong                      slot ) {
  fd_txn_e_t * bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  FD_TEST( fd_pack_insert_bundle_init( h->ctx->pack, bundle, txn_cnt )==bundle );
  for( uchar i=0U; i<txn_cnt; i++ ) {
    *bundle[ i ]->txnp = *txnp;
    bundle[ i ]->bam   = (fd_txn_bam_t){0};
    fd_memcpy( bundle[ i ]->txnp->payload+1UL, sigs[ i ], sizeof(fd_ed25519_sig_t) );
  }
  test_pack_tile_complete_bam_bundle( h, bundle, txn_cnt, seq_id, slot, slot );
}

/* Admission is bounded only by bam_work_max.  Scheduling frees a slot
   at once, so schedule and refill cycles never leak capacity. */
static void
test_pack_tile_bam_scheduling_frees_capacity( void ) {
  test_pack_tile_harness_t h[1];
  uchar                    sigs[ TEST_PACK_TILE_BAM_WORK_CAP ][ sizeof(fd_ed25519_sig_t) ];
  fd_txn_e_t               txn[1];

  test_pack_tile_harness_new( h );
  for( uchar i=0U; i<TEST_PACK_TILE_BAM_WORK_CAP; i++ ) {
    test_pack_tile_fill_sig( sigs[ i ], (uchar)( 70U + i ) );
    FD_TEST( pack_tile_track_bam_work( h->ctx, sigs[ i ], 0L, (uint)( 5U + i ), 0U, 100UL, 100UL, 1U ) );
  }

  fd_memset( txn, 0, sizeof(txn) );
  test_pack_tile_fill_sig( txn->txnp->payload+1UL, 150U );
  test_pack_tile_complete_bam_bundle( h, (fd_txn_e_t *[1]){ txn }, 1U, 50U, 100UL, 100UL );
  FD_TEST( h->ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );
  test_pack_tile_assert_last_result( h, 50U, 100UL, 1U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );
  FD_TEST( h->ctx->bam_tracking_rejected_cnt==1UL );

  test_pack_tile_schedule_bam_lead( h, sigs[ 0 ] );
  FD_TEST( h->ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP-1UL );
  fd_memset( txn, 0, sizeof(txn) );
  test_pack_tile_fill_sig( txn->txnp->payload+1UL, 151U );
  test_pack_tile_complete_bam_bundle( h, (fd_txn_e_t *[1]){ txn }, 1U, 51U, 100UL, 100UL );
  FD_TEST( h->ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );

  for( ulong i=0UL; i<3UL*TEST_PACK_TILE_BAM_WORK_CAP; i++ ) {
    uchar sig[ sizeof(fd_ed25519_sig_t) ];
    fd_memcpy( sig, h->ctx->bam_work[ 0 ].sig[ 0 ], sizeof(sig) );
    test_pack_tile_schedule_bam_lead( h, sig );
    FD_TEST( h->ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP-1UL );
    test_pack_tile_fill_sig( sig, (uchar)( 160UL + i ) );
    FD_TEST( pack_tile_track_bam_work( h->ctx, sig, 0L, (uint)( 100UL + i ), 0U, 100UL, 100UL, 1U ) );
  }

  FD_TEST( h->ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==1UL+3UL*TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( h->ctx->bam_tracking_rejected_cnt==1UL );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );
  test_pack_tile_harness_delete( h );
}

static void
test_pack_tile_bam_missing_builder_cfg_accepted( void ) {
  test_pack_tile_harness_t h[1];
  fd_txn_e_t               txn[1];

  test_pack_tile_harness_new( h );
  fd_memset( txn, 0, sizeof(txn) );
  test_pack_tile_fill_sig( txn->txnp->payload + 1UL, 91U );
  test_pack_tile_complete_bam_bundle( h, (fd_txn_e_t *[1]){ txn }, 1U, 90U, 100UL, 0UL );

  FD_TEST( test_insert_fini_call_cnt == 1UL );
  FD_TEST( test_bundle_cancel_call_cnt == 0UL );
  FD_TEST( h->ctx->current_bundle->bundle == NULL );
  FD_TEST( h->ctx->bam_work_cnt == 1UL );
  FD_TEST( !test_pack_tile_result_cnt( h ) );
  FD_TEST( h->ctx->bam_fee_meta->is_bam );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_ACCEPTED_IDX ] == 1UL );
  test_pack_tile_harness_delete( h );
}

/* V1 stores signatures after the message.  Exercise every BAM work transition
   that keys ownership by sig0 so none can silently fall back to payload+1. */
static void
test_pack_tile_bam_v1_signature_lifecycle( void ) {
  test_pack_tile_harness_t h[1];
  fd_txn_e_t               first[1]   = {0};
  fd_txn_e_t               resend[1]  = {0};
  fd_txn_e_t               cleanup[1] = {0};

  test_pack_tile_harness_new( h );
  test_pack_tile_make_v1_txn( first->txnp,   31U );
  test_pack_tile_make_v1_txn( resend->txnp,  31U );
  test_pack_tile_make_v1_txn( cleanup->txnp, 91U );

  fd_ed25519_sig_t const * first_sig = fd_txn_get_signatures( TXN(first->txnp), first->txnp->payload );
  fd_ed25519_sig_t const * resend_sig = fd_txn_get_signatures( TXN(resend->txnp), resend->txnp->payload );
  fd_ed25519_sig_t const * cleanup_sig = fd_txn_get_signatures( TXN(cleanup->txnp), cleanup->txnp->payload );
  FD_TEST( !memcmp( first_sig, resend_sig, sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( memcmp( first_sig, first->txnp->payload+1UL, sizeof(fd_ed25519_sig_t) ) );

  /* Initial insertion tracks the parsed tail signature. */
  test_pack_tile_complete_bam_bundle( h, (fd_txn_e_t *[1]){ first }, 1U, 41U, 100UL, 100UL );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, first_sig )<h->ctx->bam_work_cnt );
  FD_TEST( pack_tile_bam_work_find( h->ctx, first_sig, NULL )<h->ctx->bam_work_cnt );

  /* A same-sequence resend replaces the pending copy before insertion. */
  resend->txnp->first_seen_nanos = 20L;
  test_pack_tile_complete_bam_bundle( h, (fd_txn_e_t *[1]){ resend }, 1U, 41U, 100UL, 100UL );
  test_pack_tile_assert_deleted_sig( resend_sig );
  FD_TEST( test_insert_fini_call_cnt==2UL );
  FD_TEST( h->ctx->bam_work_cnt==1UL );

  /* Scheduling finds the same parsed signature and releases the
     ownership record at once; execution feedback then finds nothing. */
  pack_tile_bam_work_mark_txn_scheduled( h->ctx, resend, 1200L );
  FD_TEST( !h->ctx->bam_work_cnt );
  FD_TEST( pack_tile_bam_work_find( h->ctx, resend_sig, NULL )==h->ctx->bam_work_cnt );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==1UL );
  test_pack_tile_send_txn_executed( h, resend_sig );
  FD_TEST( !test_pack_tile_result_cnt( h ) );

  /* A generation barrier deletes pending V1 work by its parsed tail signature. */
  test_delete_call_cnt = 0UL;
  h->ctx->current_bundle_bam->ownership_gen = 7U;
  h->ctx->bam_ownership_gen = 7U;
  test_pack_tile_complete_bam_bundle( h, (fd_txn_e_t *[1]){ cleanup }, 1U, 42U, 101UL, 101UL );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, cleanup_sig )<h->ctx->bam_work_cnt );

  ulong generation = (8UL<<1) | 1UL;
  h->ctx->bam_gen_fseq = &generation;
  pack_tile_sync_bam_ownership_generation( h->ctx );
  FD_TEST( generation==(8UL<<1) );
  test_pack_tile_assert_deleted_sig( cleanup_sig );
  FD_TEST( !h->ctx->bam_work_cnt );

  test_pack_tile_harness_delete( h );
}

static void
test_pack_tile_sign_and_parse( fd_txn_p_t * txnp,
                               uchar *      payload_end,
                               uchar const  public_key[ 32 ],
                               uchar const  private_key[ 32 ],
                               fd_sha512_t * sha,
                               ulong         expected_payload_sz ) {
  uchar * message    = txnp->payload + 1UL + FD_TXN_SIGNATURE_SZ;
  ulong   message_sz = (ulong)( payload_end-message );
  fd_ed25519_sign( txnp->payload+1UL, message, message_sz, public_key, private_key, sha );
  FD_TEST( fd_ed25519_verify( message, message_sz, txnp->payload+1UL, public_key, sha )==FD_ED25519_SUCCESS );

  txnp->payload_sz = (ushort)((ulong)( payload_end-txnp->payload ));
  FD_TEST( txnp->payload_sz==expected_payload_sz );
  FD_TEST( fd_txn_parse( txnp->payload, txnp->payload_sz, TXN( txnp ), NULL ) );
}

/* main rejects a 256-index instruction in the transaction parser, before Pack
   can observe it.  Construct that malformed transaction alongside a valid
   control transaction so callers can exercise the current ownership boundary. */
static void
test_pack_tile_make_d18_poc_txns( fd_txn_p_t * bad_txnp,
                                  fd_txn_p_t * control_txnp ) {
  uchar private_key[ 32 ] = {1U};
  uchar public_key [ 32 ];
  uchar blockhash  [ FD_TXN_BLOCKHASH_SZ ] = {2U};

  fd_sha512_t sha[1];
  FD_TEST( fd_sha512_join( fd_sha512_new( sha ) ) );
  fd_ed25519_public_from_private( public_key, private_key, sha );

  uchar const system_transfer_one_lamport[ 12 ] = {
    2U, 0U, 0U, 0U, /* SystemInstruction::Transfer */
    1U, 0U, 0U, 0U, 0U, 0U, 0U, 0U,
  };
  uchar const set_compute_unit_limit[ 5 ] = { 2U, 0x40U, 0x42U, 0x0fU, 0U }; /* 1,000,000 CUs */

  fd_memset( bad_txnp, 0, sizeof(*bad_txnp) );
  uchar * p = bad_txnp->payload;
  *p++ = 1U; /* signature count */
  p += FD_TXN_SIGNATURE_SZ;
  *p++ = 1U; /* num_required_signatures */
  *p++ = 0U; /* num_readonly_signed_accounts */
  *p++ = 1U; /* num_readonly_unsigned_accounts: system program */
  p += fd_cu16_enc( 2U, p );
  fd_memcpy( p, public_key, FD_TXN_ACCT_ADDR_SZ );
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memset( p, 0, FD_TXN_ACCT_ADDR_SZ ); /* System Program ID */
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, blockhash, sizeof(blockhash) );
  p += sizeof(blockhash);
  p += fd_cu16_enc( 1U, p ); /* instruction count */
  *p++ = 1U; /* program_id_index: system program */
  p += fd_cu16_enc( (ushort)TEST_D18_INSTR_ACCT_CNT, p );
  fd_memset( p, 0, TEST_D18_INSTR_ACCT_CNT );
  p += TEST_D18_INSTR_ACCT_CNT;
  p += fd_cu16_enc( (ushort)sizeof(system_transfer_one_lamport), p );
  fd_memcpy( p, system_transfer_one_lamport, sizeof(system_transfer_one_lamport) );
  p += sizeof(system_transfer_one_lamport);
  uchar * message    = bad_txnp->payload + 1UL + FD_TXN_SIGNATURE_SZ;
  ulong   message_sz = (ulong)( p-message );
  fd_ed25519_sign( bad_txnp->payload+1UL, message, message_sz, public_key, private_key, sha );
  FD_TEST( fd_ed25519_verify( message, message_sz, bad_txnp->payload+1UL, public_key, sha )==FD_ED25519_SUCCESS );
  bad_txnp->payload_sz = (ushort)((ulong)( p-bad_txnp->payload ));
  FD_TEST( bad_txnp->payload_sz==438UL );
  FD_TEST( !fd_txn_parse( bad_txnp->payload, bad_txnp->payload_sz, TXN( bad_txnp ), NULL ) );

  fd_memset( control_txnp, 0, sizeof(*control_txnp) );
  p = control_txnp->payload;
  *p++ = 1U; /* signature count */
  p += FD_TXN_SIGNATURE_SZ;
  *p++ = 1U; /* num_required_signatures */
  *p++ = 0U; /* num_readonly_signed_accounts */
  *p++ = 2U; /* num_readonly_unsigned_accounts: system and compute budget */
  p += fd_cu16_enc( 3U, p );
  fd_memcpy( p, public_key, FD_TXN_ACCT_ADDR_SZ );
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memset( p, 0, FD_TXN_ACCT_ADDR_SZ ); /* System Program ID sorts first */
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, FD_COMPUTE_BUDGET_PROGRAM_ID, FD_TXN_ACCT_ADDR_SZ );
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, blockhash, sizeof(blockhash) );
  p += sizeof(blockhash);
  p += fd_cu16_enc( 2U, p ); /* instruction count */
  *p++ = 2U; /* Compute Budget Program */
  p += fd_cu16_enc( 0U, p );
  p += fd_cu16_enc( (ushort)sizeof(set_compute_unit_limit), p );
  fd_memcpy( p, set_compute_unit_limit, sizeof(set_compute_unit_limit) );
  p += sizeof(set_compute_unit_limit);
  *p++ = 1U; /* System Program */
  p += fd_cu16_enc( 2U, p );
  *p++ = 0U; /* fee payer / transfer source */
  *p++ = 0U; /* fee payer / transfer destination */
  p += fd_cu16_enc( (ushort)sizeof(system_transfer_one_lamport), p );
  fd_memcpy( p, system_transfer_one_lamport, sizeof(system_transfer_one_lamport) );
  p += sizeof(system_transfer_one_lamport);
  test_pack_tile_sign_and_parse( control_txnp, p, public_key, private_key, sha, 223UL );

  fd_txn_t const * control_txn = TXN( control_txnp );
  FD_TEST( control_txn->signature_cnt==1U && control_txn->acct_addr_cnt==3U && control_txn->instr_cnt==2U );
  FD_TEST( control_txn->instr[ 0 ].program_id==2U && control_txn->instr[ 0 ].acct_cnt==0U &&
           control_txn->instr[ 0 ].data_sz==sizeof(set_compute_unit_limit) );
}

/* Build an AdvanceNonce transaction with either an instruction signer or an
   unsigned authority, while keeping a valid message signature. */
static void
test_pack_tile_make_d26_poc_txn( fd_txn_p_t * txnp,
                                 int          signed_auth ) {
  uchar private_key[ 32 ] = {3U};
  uchar public_key [ 32 ];
  uchar blockhash  [ FD_TXN_BLOCKHASH_SZ ] = {4U};
  uchar nonce_acct [ FD_TXN_ACCT_ADDR_SZ ] = {5U};
  uchar nonce_auth [ FD_TXN_ACCT_ADDR_SZ ] = {6U};

  fd_sha512_t sha[1];
  FD_TEST( fd_sha512_join( fd_sha512_new( sha ) ) );
  fd_ed25519_public_from_private( public_key, private_key, sha );

  fd_memset( txnp, 0, sizeof(*txnp) );
  uchar * p = txnp->payload;
  *p++ = 1U; /* signature count: fee payer only */
  p += FD_TXN_SIGNATURE_SZ;
  *p++ = 1U; /* num_required_signatures */
  *p++ = 0U; /* num_readonly_signed_accounts */
  *p++ = 3U; /* recent blockhashes sysvar, nonce authority, system program */
  p += fd_cu16_enc( 5U, p );
  fd_memcpy( p, public_key, FD_TXN_ACCT_ADDR_SZ ); /* fee payer */
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, nonce_acct, FD_TXN_ACCT_ADDR_SZ );
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, (uchar const [ FD_TXN_ACCT_ADDR_SZ ]){ SYSVAR_RECENT_BLKHASH_ID }, FD_TXN_ACCT_ADDR_SZ );
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, nonce_auth, FD_TXN_ACCT_ADDR_SZ );
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memset( p, 0, FD_TXN_ACCT_ADDR_SZ ); /* System Program ID */
  p += FD_TXN_ACCT_ADDR_SZ;
  fd_memcpy( p, blockhash, sizeof(blockhash) );
  p += sizeof(blockhash);
  p += fd_cu16_enc( 1U, p ); /* instruction count */
  *p++ = 4U; /* System Program */
  p += fd_cu16_enc( 3U, p );
  *p++ = 1U; /* nonce account */
  *p++ = 2U; /* recent blockhashes sysvar */
  *p++ = (uchar)fd_int_if( signed_auth, 0, 3 ); /* fee payer signer or unsigned authority */
  p += fd_cu16_enc( 4U, p );
  FD_STORE( uint, p, 4U ); /* SystemInstruction::AdvanceNonceAccount */
  p += sizeof(uint);
  test_pack_tile_sign_and_parse( txnp, p, public_key, private_key, sha, 272UL );

  fd_txn_t const * txn = TXN( txnp );
  FD_TEST( txn->signature_cnt==1U && txn->acct_addr_cnt==5U && txn->instr_cnt==1U );
  FD_TEST( txn->instr[ 0 ].program_id==4U && txn->instr[ 0 ].acct_cnt==3U && txn->instr[ 0 ].data_sz==4U );
  FD_TEST( FD_LOAD( uint, txnp->payload+txn->instr[ 0 ].data_off )==4U );
  FD_TEST( txnp->payload[ txn->instr[ 0 ].acct_off+2UL ]==(uchar)fd_int_if( signed_auth, 0, 3 ) );
  FD_TEST( fd_txn_is_signer( txn, txnp->payload[ txn->instr[ 0 ].acct_off+2UL ] )==!!signed_auth );
}

/* Retire old BAM work before clearing override.  Readiness also prevents
   buffered BAM work from becoming eligible for ordinary scheduling. */
static void
test_pack_tile_bam_disable_retires_pending_before_override_clear( void ) {
  /* Without retirement the work remains buffered but cannot dispatch.
     The generation barrier removes that work before acknowledging handoff. */
  for( int retire_before_clear=0; retire_before_clear<2; retire_before_clear++ ) {
    test_pack_tile_harness_t h[1];
    fd_rng_t                 pack_rng[1];
    test_pack_tile_harness_new( h );
    void *      pack_mem = test_pack_tile_bam_attach_real_pack( h, pack_rng, TEST_PACK_TILE_BAM_WORK_CAP );
    fd_pack_t * pack     = h->ctx->pack;
    fd_pack_set_initializer_bundles_ready( pack );

    ulong generation = 7UL<<1;
    ulong bam_status = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
    h->ctx->bam_gen_fseq      = &generation;
    h->ctx->bam_status_fseq   = &bam_status;
    h->ctx->bam_ownership_gen = 7U;
    FD_TEST( pack_tile_bam_override_active( h->ctx ) );

    fd_txn_e_t * bundle[ 1 ];
    FD_TEST( fd_pack_insert_bundle_init( pack, bundle, 1UL )==bundle );
    fd_txn_p_t unused_invalid_txn[ 1 ];
    test_pack_tile_make_d18_poc_txns( unused_invalid_txn, bundle[ 0 ]->txnp );
    bundle[ 0 ]->bam = (fd_txn_bam_t){ .revert_on_error=1U };
    h->ctx->current_bundle_bam->scheduler_gen = 9U;
    h->ctx->current_bundle_bam->ownership_gen = 7U;
    test_pack_tile_complete_bam_bundle( h, bundle, 1U, 360001U, 101UL, 100UL );

    FD_TEST( test_insert_fini_call_cnt==1UL );
    FD_TEST( h->ctx->bam_work_cnt==1UL );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL );

    if( FD_LIKELY( retire_before_clear ) ) {
      generation = (8UL<<1) | 1UL;
      pack_tile_sync_bam_ownership_generation( h->ctx );

      FD_TEST( generation==(8UL<<1) );
      FD_TEST( h->ctx->bam_ownership_gen==8U );
      FD_TEST( h->ctx->bam_work_cnt==0UL );
      FD_TEST( test_delete_call_cnt==1UL );
      FD_TEST( fd_pack_avail_txn_cnt( pack )==0UL );
    }

    bam_status = 0UL;
    FD_TEST( !pack_tile_bam_override_active( h->ctx ) );
    /* Even a buffered candidate cannot inherit normal-mode readiness.
       Retiring it is after_credit's job, which this test doesn't run. */
    fd_txn_e_t scheduled[ FD_PACK_MAX_TXN_PER_BUNDLE ];
    FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND, 0UL,
               FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_TXN, scheduled ) );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==(ulong)!retire_before_clear );

    test_pack_tile_harness_delete( h );
    free( pack_mem );
  }
}

/* Cleanup that stops at the first bundle containing executed X leaves
   orphaned records for [B,X] and [C,X]; following all overlaps must not
   delete X twice. */
static void
test_pack_tile_bam_overlapping_signature_poc_regression( void ) {
  test_pack_tile_harness_t h[1];
  fd_rng_t                 pack_rng[1];
  test_pack_tile_harness_new( h );
  /* Bundles may use at most half of the pack depth. */
  void *      pack_mem = test_pack_tile_bam_attach_real_pack( h, pack_rng, 2UL*TEST_PACK_TILE_BAM_WORK_CAP );
  fd_pack_t * pack     = h->ctx->pack;

  uchar sigs[ 2 ][ sizeof(fd_ed25519_sig_t) ];
  test_pack_tile_fill_sig( sigs[ 1 ], 90U );

  fd_txn_p_t invalid_txn[1];
  fd_txn_p_t valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );

  uint const  first_seq_id = 140U;
  ulong const slot         = 104UL;
  for( uchar i=0U; i<3U; i++ ) {
    test_pack_tile_fill_sig( sigs[ 0 ], (uchar)( 10U+i ) );
    test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[2]){ sigs[ 0 ], sigs[ 1 ] }, 2U,
                                             first_seq_id+i, slot );
  }
  FD_TEST( fd_pack_avail_txn_cnt( pack )==6UL );

  /* Replay executed X: pack deletes every pending copy, so all three
     batches retire ALREADY_PROCESSED. */
  test_pack_tile_send_txn_executed( h, sigs[ 1 ] );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==0UL );
  FD_TEST( h->ctx->bam_work_cnt==0UL );
  test_pack_tile_assert_pending_duplicate_results( h, 0UL, first_seq_id, slot );

  test_pack_tile_harness_delete( h );
  free( pack_mem );
}

/* Inserting a bundle into a full pack makes fd_pack call delete_worst with
   a FLT_MAX threshold, which is free to evict a bundle we are still
   tracking as pending work.  Pack reports only a count, so without
   reconciliation that work item lingers with no transaction behind it --
   and because the after_frag duplicate check uses fd_pack's signature map
   as the index over pending work, a resend of the same sig0 would then be
   tracked a second time.  Uses a real pack shallower than the BAM work cap
   so the eviction is genuine rather than simulated.

   BAM bundles obey pack's depth/2 bundle cap, so a full pool also holds
   ordinary transactions, which delete_worst prefers.  It evicts a bundle
   only when all of its samples land on bundles: search the pack rng
   sequence for such an eviction. */

static void
test_pack_tile_bam_pack_evicted_bundle_is_reconciled( void ) {
  ulong const pack_depth = 4UL;
  test_pack_tile_harness_t h[1];
  fd_rng_t                 pack_rng[1];

  fd_txn_p_t invalid_txn[1];
  fd_txn_p_t valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );

  uchar       sigs[ 2 ][ sizeof(fd_ed25519_sig_t) ];
  uint  const first_seq_id = 700U;
  ulong const slot         = 104UL;
  test_pack_tile_fill_sig( sigs[ 0 ], 30U );
  test_pack_tile_fill_sig( sigs[ 1 ], 31U );

  void *      pack_mem             = NULL;
  fd_pack_t * pack                 = NULL;
  ulong       evicted_stage_before = 0UL;
  ulong       results_before       = 0UL;
  for( uint rng_seq=0U;; rng_seq++ ) {
    FD_TEST( rng_seq<64U );
    test_pack_tile_harness_new( h );
    pack_mem = test_pack_tile_bam_attach_real_pack( h, pack_rng, pack_depth );
    fd_rng_seq_set( pack_rng, rng_seq );
    pack = h->ctx->pack;

    /* Fill pack exactly to depth: one tracked BAM bundle, the rest
       ordinary transactions.  Nothing is evicted yet. */
    test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[1]){ sigs[ 0 ] }, 1U, first_seq_id, slot );
    for( uchar i=0U; i<(uchar)(pack_depth-1UL); i++ ) {
      fd_txn_e_t * spot = fd_pack_insert_txn_init( pack );
      *spot->txnp = *valid_txn;
      spot->bam = (fd_txn_bam_t){0};
      spot->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_QUIC;
      test_pack_tile_fill_sig( spot->txnp->payload+1UL, (uchar)( 40U+i ) );
      ulong deleted;
      FD_TEST( fd_pack_insert_txn_fini( pack, spot, slot, &deleted )>=0 && !deleted );
    }
    FD_TEST( h->ctx->bam_work_cnt==1UL );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==pack_depth );
    FD_TEST( !fd_pack_bundle_evicted_cnt( pack ) );

    evicted_stage_before = h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_PENDING_EVICTED_IDX ];
    results_before       = test_pack_tile_result_cnt( h );

    test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[1]){ sigs[ 1 ] }, 1U, first_seq_id+1U, slot );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==pack_depth );
    if( fd_pack_bundle_evicted_cnt( pack ) ) break;

    /* delete_worst evicted an ordinary transaction instead. */
    FD_TEST( h->ctx->bam_work_cnt==2UL );
    test_pack_tile_harness_delete( h );
    free( pack_mem );
  }

  FD_TEST( fd_pack_bundle_evicted_cnt( pack )==1UL );
  FD_TEST( h->ctx->bam_pack_bundle_evicted_cnt==1UL );

  /* One work item was appended and the silently evicted one was retired. */
  FD_TEST( h->ctx->bam_work_cnt==1UL );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_PENDING_EVICTED_IDX ]
           ==evicted_stage_before+1UL );
  FD_TEST( test_pack_tile_result_cnt( h )==results_before+1UL );

  /* The retired sequence is reported as losing the priority contest, which
     is what actually happened to it. */
  test_pack_tile_assert_result( test_pack_tile_result( h, results_before ), first_seq_id, slot, 1U,
                                FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, sigs[ 0 ] )==h->ctx->bam_work_cnt );

  /* Replaying the evicted sequence must leave every tracked sig0 pending in
     pack exactly once. */
  test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[1]){ sigs[ 0 ] }, 1U, first_seq_id, slot );

  for( ulong i=0UL; i<h->ctx->bam_work_cnt; i++ ) {
    FD_TEST( fd_pack_contains_bam_bundle( pack,
                                         (fd_ed25519_sig_t const *)(void const *)&h->ctx->bam_work[ i ].sig[ 0 ],
                                         h->ctx->bam_work[ i ].seq_id,
                                         h->ctx->bam_work[ i ].scheduler_gen,
                                         1 ) );
    for( ulong j=i+1UL; j<h->ctx->bam_work_cnt; j++ ) {
      FD_TEST( memcmp( h->ctx->bam_work[ i ].sig[ 0 ],
                       h->ctx->bam_work[ j ].sig[ 0 ],
                       sizeof(fd_ed25519_sig_t) ) );
    }
  }

  test_pack_tile_harness_delete( h );
  free( pack_mem );
}

/* fd_pack accepts duplicate signatures -- it never returns
   FD_PACK_INSERT_REJECT_DUPLICATE -- so a bundle's leading transaction can
   already sit in pack under a signature the tile does not track as BAM
   work.  Runs with the BAM override active, because that is the mode where
   it matters and where it is least obvious: the override refuses new
   non-BAM transactions, but it does not purge the ones already in pack,
   and those stay in fd_pack's signature map until they expire or
   land.  A hit in that map is therefore only a hint that the pending suffix
   is worth scanning, never grounds to reject the bundle. */

static void
test_pack_tile_bam_sig0_shared_with_untracked_pack_txn_is_accepted( void ) {
  test_pack_tile_harness_t h[1];
  fd_rng_t                 pack_rng[1];
  ulong                    bam_status_fseq = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;

  test_pack_tile_harness_new( h );
  h->ctx->bam_status_fseq = &bam_status_fseq;
  void * pack_mem = test_pack_tile_bam_attach_real_pack( h, pack_rng, 8UL );
  fd_pack_t * pack = h->ctx->pack;

  fd_txn_p_t invalid_txn[1];
  fd_txn_p_t valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );

  uchar shared_sig[ sizeof(fd_ed25519_sig_t) ];
  test_pack_tile_fill_sig( shared_sig, 61U );

  /* Put shared_sig into pack without telling the tile about it. */
  fd_txn_e_t * untracked[ 1 ];
  FD_TEST( fd_pack_insert_bundle_init( pack, untracked, 1UL )==untracked );
  *untracked[ 0 ]->txnp = *valid_txn;
  untracked[ 0 ]->bam = (fd_txn_bam_t){0};
  fd_memcpy( untracked[ 0 ]->txnp->payload+1UL, shared_sig, sizeof(fd_ed25519_sig_t) );
  ulong deleted = 0UL;
  FD_TEST( fd_pack_insert_bundle_fini( pack, untracked, 1UL, 100UL, 0, NULL, &deleted )>=0 );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL );
  FD_TEST( !fd_pack_contains_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)shared_sig, 0U, 0U, 0 ) );
  FD_TEST( !h->ctx->bam_work_cnt );

  /* A BAM bundle whose sig0 collides with it must still be inserted. */
  ulong const cancel_before = test_bundle_cancel_call_cnt;
  test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[1]){ shared_sig }, 1U, 900U, 104UL );

  FD_TEST( test_bundle_cancel_call_cnt==cancel_before );
  FD_TEST( h->ctx->bam_work_cnt==1UL );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, shared_sig )<h->ctx->bam_work_cnt );
  FD_TEST( !h->ctx->insert_result[ FD_PACK_INSERT_REJECT_DUPLICATE + FD_PACK_INSERT_RETVAL_OFF ] );

  test_pack_tile_harness_delete( h );
  free( pack_mem );
}

/* Same premise, reached without any non-BAM transaction being involved:
   bundle A carries Y in a non-leading position, so pack holds Y while no
   bam_work has sig[0]==Y.  Bundle B leading with Y is not a duplicate of A
   and must be accepted.  Reachable with the BAM override active and pack
   holding nothing but BAM work, so it is purely a BAM-to-BAM overlap. */

static void
test_pack_tile_bam_overlapping_bundle_leading_sig_is_accepted( void ) {
  test_pack_tile_harness_t h[1];
  fd_rng_t                 pack_rng[1];
  ulong                    bam_status_fseq = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;

  test_pack_tile_harness_new( h );
  h->ctx->bam_status_fseq = &bam_status_fseq;
  void * pack_mem = test_pack_tile_bam_attach_real_pack( h, pack_rng, 8UL );
  fd_pack_t * pack = h->ctx->pack;

  fd_txn_p_t invalid_txn[1];
  fd_txn_p_t valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );

  uchar sig_x[ sizeof(fd_ed25519_sig_t) ];
  uchar sig_y[ sizeof(fd_ed25519_sig_t) ];
  uchar sig_z[ sizeof(fd_ed25519_sig_t) ];
  test_pack_tile_fill_sig( sig_x, 71U );
  test_pack_tile_fill_sig( sig_y, 72U );
  test_pack_tile_fill_sig( sig_z, 73U );

  /* Bundle A = [X,Y], tracked.  bam_work holds sig[0]==X, sig[1]==Y. */
  test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[2]){ sig_x, sig_y }, 2U, 910U, 104UL );
  FD_TEST( h->ctx->bam_work_cnt==1UL );
  FD_TEST( !fd_pack_contains_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig_y, 0U, 0U, 0 ) );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, sig_y )==h->ctx->bam_work_cnt );

  /* Bundle B = [Y,Z] leads with Y. */
  ulong const cancel_before = test_bundle_cancel_call_cnt;
  test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[2]){ sig_y, sig_z }, 2U, 911U, 104UL );

  FD_TEST( test_bundle_cancel_call_cnt==cancel_before );
  FD_TEST( h->ctx->bam_work_cnt==2UL );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, sig_y )<h->ctx->bam_work_cnt );

  /* Replacing B must delete B exactly.  Signature-wide deletion by Y would
     also delete A because Y is A's non-leading transaction. */
  test_pack_tile_complete_real_bam_bundle( h, valid_txn, (uchar const *[2]){ sig_y, sig_z }, 2U, 911U, 104UL );

  FD_TEST( h->ctx->bam_work_cnt==2UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==4UL );
  FD_TEST( fd_pack_contains_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig_x, 910U, 0U, 1 ) );
  FD_TEST( fd_pack_contains_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig_y, 911U, 0U, 1 ) );

  /* Simulate pack having evicted B.  A still carries Y as a non-leading
     signature, so reconciliation must use the exact BAM identity and retire
     only B's work item. */
  FD_TEST( fd_pack_delete_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig_y, 911U, 0U )==2UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
  FD_TEST( !fd_pack_contains_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig_y, 911U, 0U, 1 ) );

  ulong results_before = test_pack_tile_result_cnt( h );
  pack_tile_reconcile_pending_bam_work( h->ctx );
  FD_TEST( h->ctx->bam_work_cnt==1UL );
  FD_TEST( pack_tile_bam_work_find_by_sig0( h->ctx, sig_x )<h->ctx->bam_work_cnt );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
  FD_TEST( test_pack_tile_result_cnt( h )==results_before+1UL );
  test_pack_tile_assert_last_result( h, 911U, 104UL, 2U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );

  test_pack_tile_harness_delete( h );
  free( pack_mem );
}

/* An old member reference slot cannot override the batch's missed target.
   Report one OUTSIDE_SLOT result only after all members have arrived. */
static void
test_pack_tile_bam_old_member_does_not_override_missed_target( void ) {
  test_pack_tile_harness_t h[1];
  fd_txn_e_t               txns[ 3 ];
  test_pack_tile_harness_new( h );
  fd_memset( txns, 0, sizeof(txns) );

  uint   seq_id             = 601U;
  ushort scheduler_gen      = 7U;
  ulong  blockhash_height   = 500UL;
  ulong  max_schedule_slot  = 600UL;
  h->ctx->bam_min_admission_slot = max_schedule_slot+1UL;

  test_pack_tile_fill_sig( txns[ 0 ].txnp->payload+1UL, 141U );
  txns[ 0 ].txnp->source_tpu                         = FD_TXN_M_TPU_SOURCE_BAM;
  txns[ 0 ].bam.batch_idx                      = 0U;
  h->ctx->current_bundle->id                         = (ulong)seq_id+1UL;
  h->ctx->current_bundle->txn_cnt                    = 3UL;
  h->ctx->current_bundle->txn_received               = 1UL;
  h->ctx->current_bundle->min_blockhash_height       = blockhash_height;
  h->ctx->current_bundle->bundle                     = h->ctx->current_bundle->_txn;
  h->ctx->current_bundle_bam->max_schedule_slot      = max_schedule_slot;
  h->ctx->current_bundle_bam->scheduler_gen          = scheduler_gen;
  h->ctx->current_bundle_bam->ownership_gen          = 0U;
  h->ctx->current_bundle_bam->is_bam                 = 1;
  for( uchar batch_idx=0U; batch_idx<3U; batch_idx++ ) h->ctx->current_bundle->_txn[ batch_idx ] = &txns[ batch_idx ];

  for( uchar batch_idx=1U; batch_idx<3U; batch_idx++ ) {
    test_pack_tile_send_bam_resolv_frag( h,
                                         seq_id,
                                         scheduler_gen,
                                         0U,
                                         max_schedule_slot,
                                         batch_idx,
                                         3U,
                                         1,
                                         batch_idx==1U ? 10UL : blockhash_height,
                                         (uchar)( 160U+batch_idx ) );
    if( FD_LIKELY( batch_idx==1U ) ) {
      FD_TEST( h->ctx->current_bundle->txn_received==(ulong)batch_idx+1UL );
      FD_TEST( !test_pack_tile_result_cnt( h ) );
      /* Members of another batch, scheduler or ownership generation, or
         out of order, never continue this batch: each is dropped. */
      for( uint k=0U; k<4U; k++ ) {
        test_pack_tile_send_bam_resolv_frag( h, seq_id+(uint)(k==0U), (ushort)( scheduler_gen+(k==1U) ), (ushort)(k==2U),
                                             max_schedule_slot, k==3U ? 1U : 2U, 3U, 1, blockhash_height,
                                             (uchar)( 170U+k ) );
        FD_TEST( h->ctx->current_bundle->txn_received==2UL && !test_pack_tile_result_cnt( h ) );
      }
    }
  }

  FD_TEST( test_insert_fini_call_cnt==0UL );
  FD_TEST( test_bundle_cancel_call_cnt==1UL );
  FD_TEST( test_bundle_cancel_last_txn_cnt==3UL );
  FD_TEST( h->ctx->current_bundle->bundle==NULL );
  FD_TEST( !h->ctx->current_bundle_bam->is_bam );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );

  fd_bam_bundle_result_t const * rejected = test_pack_tile_assert_last_result( h,
                                                                              seq_id,
                                                                              max_schedule_slot,
                                                                              3U,
                                                                              FD_BAM_SCHED_ERR_OUTSIDE_SLOT,
                                                                              0U );
  FD_TEST( !rejected->transaction_err_count );

  pack_tile_abandon_current_bam_bundle( h->ctx, PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_NEW_SEQ_BEFORE_COMPLETE );
  pack_tile_abandon_current_bam_bundle( h->ctx, PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_LEADER_SLOT_END );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );

  test_pack_tile_harness_delete( h );
}

/* Stale pending work is deleted from pack and its results are published
   at once, in bam_work order.  Results hold no tracking capacity: right
   after evicting a full bam_work, a full bam_work_max is admitted. */
static void
test_pack_tile_bam_stale_pending_work_results_fifo( void ) {
  test_pack_tile_harness_t h[1];
  uchar                    sigs[ TEST_PACK_TILE_BAM_WORK_CAP+1UL ][ sizeof(fd_ed25519_sig_t) ];

  test_pack_tile_harness_new( h );

  /* Singles, then a two-transaction bundle, up to capacity. */
  for( uchar i=0U; i<=TEST_PACK_TILE_BAM_WORK_CAP; i++ ) test_pack_tile_fill_sig( sigs[ i ], (uchar)( 40U + 10U*i ) );
  for( uchar i=0U; i<TEST_PACK_TILE_BAM_WORK_CAP; i++ ) {
    uchar txn_cnt = (uchar)( 1U+(i==TEST_PACK_TILE_BAM_WORK_CAP-1U) );
    FD_TEST( pack_tile_track_bam_work( h->ctx, sigs[ i ], 0L, (uint)( 100U + i ), 0U, 100UL, 100UL, txn_cnt ) );
  }
  FD_TEST( h->ctx->bam_work_cnt == TEST_PACK_TILE_BAM_WORK_CAP );

  h->ctx->bam_min_admission_slot = 101UL;
  pack_tile_evict_invalid_pending_bam_work( h->ctx, 0 );

  FD_TEST( test_delete_call_cnt == TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( !memcmp( test_delete_last_sig, sigs[ TEST_PACK_TILE_BAM_WORK_CAP-1UL ], sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( h->ctx->bam_work_cnt == 0UL );
  FD_TEST( test_pack_tile_result_cnt( h ) == TEST_PACK_TILE_BAM_WORK_CAP );
  for( ulong i=0UL; i<TEST_PACK_TILE_BAM_WORK_CAP; i++ ) {
    test_pack_tile_assert_result( test_pack_tile_result( h, i ), (uint)( 100UL + i ), 100UL,
                                  (uchar)( 1UL+(i==TEST_PACK_TILE_BAM_WORK_CAP-1UL) ), FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );
  }
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_PENDING_ENTERED_IDX ] == TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_PENDING_EVICTED_IDX ] == TEST_PACK_TILE_BAM_WORK_CAP );

  /* The evicted sig0s, and then one more, at the next slot */
  for( uchar i=0U; i<=TEST_PACK_TILE_BAM_WORK_CAP; i++ ) {
    FD_TEST( pack_tile_track_bam_work( h->ctx, sigs[ i ], 0L, (uint)( 200U + i ), 0U, 102UL, 102UL, 1U )==(i<TEST_PACK_TILE_BAM_WORK_CAP) );
  }
  FD_TEST( h->ctx->bam_work_cnt == TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( test_pack_tile_result_cnt( h ) == TEST_PACK_TILE_BAM_WORK_CAP );

  test_pack_tile_harness_delete( h );
}

/* A resend of pending sig0 under the same seq_id, scheduler generation
   and slot replaces the old group before insertion: reusing it would
   carry stale indices into the replacement and can overflow bundle_idx.
   Any other seq_id, generation or slot is a duplicate and is rejected
   before insertion. */
static void
test_pack_tile_bam_pending_duplicate_before_insert( uint   new_seq_id,
                                                    ushort new_gen,
                                                    ulong  new_slot ) {
  test_pack_tile_harness_t h[1];
  uchar                    old_sigs[ 2UL * sizeof(fd_ed25519_sig_t) ];
  fd_txn_e_t               new_txn[1];
  int                      replace = new_seq_id==10U && !new_gen && new_slot==100UL;

  test_pack_tile_harness_new( h );
  fd_memset( new_txn, 0, sizeof(new_txn) );

  test_pack_tile_fill_sig( old_sigs + 0UL, 21U );
  test_pack_tile_fill_sig( old_sigs + sizeof(fd_ed25519_sig_t), 31U );
  fd_memcpy( new_txn[ 0 ].txnp->payload + 1UL, old_sigs, sizeof(fd_ed25519_sig_t) );
  new_txn->txnp->first_seen_nanos = 20L;

  FD_TEST( pack_tile_track_bam_work( h->ctx, old_sigs, 10L, 10U, 0U, 100UL, 100UL, 2U ) );
  FD_TEST( h->ctx->bam_work_cnt == 1UL );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_PENDING_ENTERED_IDX ] == 1UL );

  h->ctx->current_bundle_bam->scheduler_gen = new_gen;
  test_pack_tile_complete_bam_bundle( h, (fd_txn_e_t *[1]){ new_txn }, 1U,
                                      new_seq_id, new_slot, new_slot );

  if( replace ) {
    test_pack_tile_assert_deleted_sig( old_sigs );
    FD_TEST( test_delete_before_insert_fini );
  } else {
    FD_TEST( test_delete_call_cnt == 0UL );
    FD_TEST( test_bundle_cancel_last_txn_cnt == 1UL );
  }
  FD_TEST( test_insert_fini_call_cnt == (ulong)replace );
  FD_TEST( test_bundle_cancel_call_cnt == (ulong)!replace );
  FD_TEST( h->ctx->current_bundle->bundle == NULL );
  FD_TEST( h->ctx->current_bundle_bam->is_bam == 0 );

  FD_TEST( h->ctx->bam_work_cnt == 1UL );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_PENDING_ENTERED_IDX ] == 1UL+(ulong)replace );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_ACCEPTED_IDX ] == (ulong)replace );
  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_REJECTED_PRE_PENDING_IDX ] == (ulong)!replace );

  ulong work_idx = pack_tile_bam_work_find_by_sig0( h->ctx, old_sigs );
  FD_TEST( work_idx<h->ctx->bam_work_cnt );
  FD_TEST( h->ctx->bam_work[ work_idx ].seq_id == 10U );
  FD_TEST( h->ctx->bam_work[ work_idx ].max_schedule_slot == 100UL );
  FD_TEST( h->ctx->bam_work[ work_idx ].txn_cnt == (replace ? 1U : 2U) );

  FD_TEST( test_pack_tile_result_cnt( h ) == (ulong)!replace );
  if( !replace ) {
    /* A duplicate sig0 is retryable (CONTAINER_FULL), never ALREADY_PROCESSED,
       which would poison the node's per-slot rejection cache. */
    FD_TEST( test_pack_tile_assert_last_result( h, new_seq_id, new_slot, 1U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U )->scheduler_gen==new_gen );
  }

  test_pack_tile_harness_delete( h );
}

/* Consecutive results wrapping the result dcache stay in order. */
static void
test_pack_tile_bam_result_dcache_wrap_preserves_order( void ) {
  test_pack_tile_harness_t h[1];
  test_pack_tile_harness_new( h );

  fd_pack_out_ctx_t * out = &h->ctx->bam_result_out;
  out->chunk = out->wmark;

  fd_bam_bundle_result_t first  = fd_bam_result_base( 100U, 0U, 100UL, 1U );
  fd_bam_bundle_result_t second = fd_bam_result_base( 101U, 0U, 101UL, 1U );
  pack_tile_publish_bam_result( h->ctx, &first  );
  FD_TEST( out->chunk==out->chunk0 );
  pack_tile_publish_bam_result( h->ctx, &second );

  FD_TEST( test_pack_tile_result_cnt( h )==2UL );
  FD_TEST( h->out->mcaches[ 0 ][ 0 ].chunk==out->wmark );
  FD_TEST( h->out->mcaches[ 0 ][ 1 ].chunk==out->chunk0 );
  test_pack_tile_assert_result( test_pack_tile_result( h, 0UL ), 100U, 100UL, 1U, FD_BAM_SCHED_ERR_NONE, 0U );
  test_pack_tile_assert_result( test_pack_tile_result( h, 1UL ), 101U, 101UL, 1U, FD_BAM_SCHED_ERR_NONE, 0U );

  test_pack_tile_harness_delete( h );
}

/* Defaulting every pack reject to index zero misattributes later-member
   failures.  Carry reject_txn_idx to the wire and cancel only unaffected peers. */
static void
test_pack_tile_bam_result_mapping_insert_reject( void ) {
  test_pack_tile_harness_t h[1];

  test_pack_tile_harness_new( h );

  pack_tile_publish_bam_insert_reject( h->ctx, 77U, 0U, 123UL, 2U, 0UL, FD_PACK_INSERT_REJECT_DUPLICATE );

  FD_TEST( test_pack_tile_result_cnt( h ) == 1UL );
  /* A duplicate sig0 is retryable, never ALREADY_PROCESSED. */
  test_pack_tile_assert_last_result( h, 77U, 123UL, 2U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );

  pack_tile_publish_bam_insert_reject( h->ctx, 82U, 0U, 128UL, 2U, 1UL, FD_PACK_INSERT_REJECT_ACCT_BLOCKLIST );

  FD_TEST( test_pack_tile_result_cnt( h ) == 2UL );
  fd_bam_bundle_result_t acct_blocklist = *test_pack_tile_assert_last_result( h, 82U, 128UL, 2U, FD_BAM_SCHED_ERR_NONE, 2U );
  FD_TEST( acct_blocklist.bundle_err           == FD_BAM_BUNDLE_ERR_NONE );
  FD_TEST( acct_blocklist.transaction_err[ 0 ] == FD_BAM_PB_TRANSACTION_ERROR_REASON_COMMIT_CANCELLED );
  FD_TEST( acct_blocklist.transaction_err[ 1 ] == FD_BAM_PB_TRANSACTION_ERROR_REASON_SANITIZE_FAILURE );
  FD_TEST( acct_blocklist.sanitize_success[ 0 ] && acct_blocklist.sanitize_success[ 1 ] );

  pack_tile_publish_bam_insert_reject( h->ctx, 81U, 0U, 127UL, 2U, 1UL, FD_PACK_INSERT_REJECT_INSTR_ACCT_CNT );

  FD_TEST( test_pack_tile_result_cnt( h ) == 3UL );
  fd_bam_bundle_result_t const * instr_acct_cnt = test_pack_tile_assert_last_result( h, 81U, 127UL, 2U, FD_BAM_SCHED_ERR_NONE, 0U );
  FD_TEST( instr_acct_cnt->bundle_err   == FD_BAM_BUNDLE_ERR_DESER );
  FD_TEST( instr_acct_cnt->deser_index  == 1U );
  FD_TEST( instr_acct_cnt->deser_reason == FD_BAM_PB_DESERIALIZATION_ERROR_REASON_SANITIZE_ERROR );

  pack_tile_publish_bam_insert_reject( h->ctx, 78U, 0U, 124UL, 1U, ULONG_MAX, FD_PACK_INSERT_REJECT_PRIORITY );

  FD_TEST( test_pack_tile_result_cnt( h ) == 4UL );
  test_pack_tile_assert_last_result( h, 78U, 124UL, 1U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );

  test_pack_tile_harness_delete( h );
}

static void
test_pack_tile_bam_result_mapping_tracking_reject( void ) {
  test_pack_tile_harness_t h[1];
  fd_ed25519_sig_t         sig0[1];

  test_pack_tile_harness_new( h );
  h->ctx->highest_observed_block_height = 200UL;
  test_pack_tile_fill_sig( (uchar *)sig0, 33U );

  pack_tile_publish_bam_tracking_reject( h->ctx,
                                         sig0,
                                         0L,
                                         88U,
                                         0U,
                                         201UL,
                                         199UL,
                                         2U );

  test_pack_tile_assert_deleted_sig( sig0 );
  FD_TEST( h->ctx->bam_tracking_rejected_cnt == 1UL );
  FD_TEST( h->ctx->bam_tracking_rejected_txn_cnt == 2UL );

  FD_TEST( h->ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_REJECTED_PRE_PENDING_IDX ] == 1UL );

  FD_TEST( test_pack_tile_result_cnt( h ) == 1UL );
  test_pack_tile_assert_last_result( h, 88U, 201UL, 2U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );

  test_pack_tile_harness_delete( h );
}

/* Reprocessing an abandoned partial batch can overwrite OUTSIDE_LEADER_SLOT
   with deserialization failure or emit twice.  Pack must remain sole owner. */
static void
test_pack_tile_bam_atomic_abandon_result_mapping( void ) {
  pack_tile_bam_bundle_assembly_abandon_reason_t const reasons[] = {
    PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_NEW_SEQ_BEFORE_COMPLETE,
    PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_LEADER_SLOT_END,
    PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_SLOT_DEADLINE,
  };

  for( ulong reason_idx=0UL; reason_idx<sizeof(reasons)/sizeof(reasons[0]); reason_idx++ ) {
    test_pack_tile_harness_t h[1];
    fd_txn_e_t               old_txns[ 2 ];

    test_pack_tile_harness_new( h );
    fd_memset( old_txns, 0, sizeof(old_txns) );
    uint  seq_id             = 321U + (uint)reason_idx;
    _Bool is_new_seq_abandon = reasons[ reason_idx ]==PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_NEW_SEQ_BEFORE_COMPLETE;

    test_pack_tile_fill_sig( old_txns[ 0 ].txnp->payload + 1UL, 1U );
    test_pack_tile_fill_sig( old_txns[ 1 ].txnp->payload + 1UL, 2U );
    old_txns[ 0 ].bam = (fd_txn_bam_t){0};
    old_txns[ 1 ].bam = (fd_txn_bam_t){0};

    h->ctx->current_bundle->id                 = (ulong)seq_id + 1UL;
    h->ctx->current_bundle->txn_cnt            = 3UL;
    h->ctx->current_bundle->txn_received       = 2UL;
    h->ctx->current_bundle->min_blockhash_height = 500UL;
    h->ctx->current_bundle->_txn[ 0 ]          = &old_txns[ 0 ];
    h->ctx->current_bundle->_txn[ 1 ]          = &old_txns[ 1 ];
    h->ctx->current_bundle->bundle             = h->ctx->current_bundle->_txn;
    h->ctx->current_bundle_bam->max_schedule_slot = 600UL;
    h->ctx->current_bundle_bam->is_bam            = 1;

    pack_tile_abandon_current_bam_bundle( h->ctx, reasons[ reason_idx ] );

    FD_TEST( test_bundle_cancel_call_cnt == 1UL );
    FD_TEST( test_bundle_cancel_last_txn_cnt == 3UL );
    FD_TEST( h->ctx->current_bundle->bundle == NULL );
    FD_TEST( h->ctx->current_bundle_bam->is_bam == (uchar)!is_new_seq_abandon );
    FD_TEST( test_pack_tile_result_cnt( h ) == (ulong)is_new_seq_abandon );

    if( FD_UNLIKELY( !is_new_seq_abandon ) ) {
      uchar resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
      ulong sz = test_pack_tile_prepare_resolv_frag( h, resolved_buf, test_pack_tile_non_vote, test_pack_tile_non_vote_sz, FD_TXN_M_TPU_SOURCE_BAM, 500UL );
      fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
      txnm->bam.max_schedule_slot          = 600UL;
      txnm->bam.seq_id                     = seq_id;
      txnm->bam.txn_cnt                    = 3U;
      txnm->bam.batch_idx                  = 2U;
      txnm->bam.revert_on_error            = 1;
      txnm->block_engine.bundle_id         = (ulong)txnm->bam.seq_id + 1UL;

      during_frag( h->ctx, 0UL, 0UL, 500UL, 0UL, sz, 0UL );
      FD_TEST( h->ctx->is_bundle == PACK_TILE_BUNDLE_KIND_BAM );
      after_frag( h->ctx, 0UL, 0UL, 500UL, sz, 0UL, 0UL, &h->out->stem );

      FD_TEST( h->ctx->current_bundle->bundle == NULL );
      FD_TEST( !h->ctx->current_bundle_bam->is_bam );
      FD_TEST( test_bundle_cancel_call_cnt == 1UL );
      FD_TEST( test_pack_tile_result_cnt( h ) == 1UL );
    }

    fd_bam_bundle_result_t const * published = test_pack_tile_assert_last_result( h, seq_id, 600UL, 3U,
                                                                                 is_new_seq_abandon ? FD_BAM_SCHED_ERR_NONE : FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );
    if( FD_LIKELY( is_new_seq_abandon ) ) {
      FD_TEST( published->bundle_err   == FD_BAM_BUNDLE_ERR_DESER );
      FD_TEST( published->deser_index  == 2U );
      FD_TEST( published->deser_reason == FD_BAM_PB_DESERIALIZATION_ERROR_REASON_SANITIZE_ERROR );
    } else {
      FD_TEST( published->bundle_err == FD_BAM_BUNDLE_ERR_NONE );
    }

    test_pack_tile_harness_delete( h );
  }
}

/* If verify or resolver publishes an incomplete-batch failure directly, pack
   publishes a second terminal result.  Preprocessing stages must defer to pack. */
static void
test_pack_tile_bam_preprocess_marker_has_one_terminal_owner( void ) {
  for( ulong timeout_first=0UL; timeout_first<2UL; timeout_first++ ) {
    test_pack_tile_harness_t h[1];
    fd_txn_e_t               tx0[1];
    uchar                    resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
    uint                     seq_id = (uint)( 400UL+timeout_first );

    test_pack_tile_harness_new( h );
    fd_memset( tx0, 0, sizeof(tx0) );
    test_pack_tile_fill_sig( tx0->txnp->payload+1UL, 9U );

    h->ctx->current_bundle->id                 = (ulong)seq_id+1UL;
    h->ctx->current_bundle->txn_cnt            = 3UL;
    h->ctx->current_bundle->txn_received       = 1UL;
    h->ctx->current_bundle->min_blockhash_height = 500UL;
    h->ctx->current_bundle->_txn[ 0 ]          = tx0;
    h->ctx->current_bundle->bundle             = h->ctx->current_bundle->_txn;
    h->ctx->current_bundle_bam->max_schedule_slot = 600UL;
    h->ctx->current_bundle_bam->scheduler_gen     = 7U;
    h->ctx->current_bundle_bam->is_bam            = 1U;

    if( FD_UNLIKELY( timeout_first ) ) {
      pack_tile_abandon_current_bam_bundle( h->ctx, PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_SLOT_DEADLINE );
      FD_TEST( !test_pack_tile_result_cnt( h ) );
      FD_TEST( h->ctx->current_bundle_bam->is_bam );
    }

    ulong sz = test_pack_tile_prepare_resolv_frag( h, resolved_buf, test_pack_tile_non_vote,
                                                   test_pack_tile_non_vote_sz, FD_TXN_M_TPU_SOURCE_BAM, 500UL );
    fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
    txnm->bam.max_schedule_slot = 600UL;
    txnm->bam.seq_id            = seq_id;
    txnm->bam.scheduler_gen      = 7U;
    txnm->bam.txn_cnt            = 3U;
    txnm->bam.batch_idx          = 1U;
    txnm->bam.revert_on_error    = 1U;
    txnm->bam.preprocess_failed  = 1U;
    txnm->block_engine.bundle_id = (ulong)seq_id+1UL;

    during_frag( h->ctx, 0UL, 0UL, 500UL, 0UL, sz, 0UL );
    after_frag( h->ctx, 0UL, 0UL, 500UL, sz, 0UL, 0UL, &h->out->stem );

    FD_TEST( !h->ctx->current_bundle_bam->is_bam );
    FD_TEST( h->ctx->current_bundle->bundle==NULL );
    FD_TEST( test_pack_tile_result_cnt( h )==1UL );
    FD_TEST( test_bundle_cancel_call_cnt==1UL );

    pack_tile_abandon_current_bam_bundle( h->ctx, PACK_TILE_BAM_BUNDLE_ASSEMBLY_ABANDON_SLOT_DEADLINE );
    FD_TEST( test_pack_tile_result_cnt( h )==1UL );

    fd_bam_bundle_result_t const * published =
        test_pack_tile_assert_last_result( h, seq_id, 600UL, 3U, FD_BAM_SCHED_ERR_NONE, 0U );
    FD_TEST( published->bundle_err   == FD_BAM_BUNDLE_ERR_DESER );
    FD_TEST( published->deser_index  == 1U );
    FD_TEST( published->deser_reason == FD_BAM_PB_DESERIALIZATION_ERROR_REASON_SANITIZE_ERROR );

    test_pack_tile_harness_delete( h );
  }
}

/* Pack publishes each result on bam_stem as soon as it is known, from
   during_frag as from after_frag: the callback that decides the result
   advances the result link by one, and nothing waits for a later
   callback.  after_frag is given another stem to show results do not
   use it. */
static void
test_pack_tile_bam_results_publish_immediately( void ) {
  test_pack_tile_harness_t h[1];
  test_pack_tile_out_t     other[1];
  fd_rng_t                 pack_rng[1];
  uchar                    buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

  test_pack_tile_harness_new( h );
  test_pack_tile_out_new( other );
  void * pack_mem = test_pack_tile_bam_attach_real_pack( h, pack_rng, 8UL );
  test_cancel_use_real_pack = 1;
  fd_txn_p_t invalid_txn[1], valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );
  uchar const * payload    = valid_txn->payload;
  ulong         payload_sz = valid_txn->payload_sz;

  /* during_frag answers a member that failed preprocessing */
  ulong sz = test_pack_tile_prepare_bam_resolv_frag( h, buf, payload, payload_sz, 410U, 0U, 0U, 600UL, 0U, 1U, 0, 500UL, 80U );
  ((fd_txn_m_t *)buf)->bam.preprocess_failed = 1U;
  during_frag( h->ctx, 0UL, 0UL, 500UL, 0UL, sz, 0UL );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );
  fd_bam_bundle_result_t const * res = test_pack_tile_assert_last_result( h, 410U, 600UL, 1U, FD_BAM_SCHED_ERR_NONE, 0U );
  FD_TEST( res->bundle_err==FD_BAM_BUNDLE_ERR_DESER && !res->deser_index );
  after_frag( h->ctx, 0UL, 0UL, 500UL, sz, 0UL, 0UL, &other->stem );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );

  /* during_frag answers a partial batch the next batch abandons; the
     next batch's insertion in after_frag publishes nothing */
  test_pack_tile_send_bam_resolv_frag( h, 411U, 0U, 0U, 600UL, 0U, 2U, 1, 500UL, 81U );
  FD_TEST( test_pack_tile_result_cnt( h )==1UL );
  sz = test_pack_tile_prepare_bam_resolv_frag( h, buf, payload, payload_sz, 412U, 0U, 0U, 600UL, 0U, 1U, 0, 500UL, 82U );
  during_frag( h->ctx, 0UL, 0UL, 500UL, 0UL, sz, 0UL );
  FD_TEST( test_pack_tile_result_cnt( h )==2UL );
  res = test_pack_tile_assert_last_result( h, 411U, 600UL, 2U, FD_BAM_SCHED_ERR_NONE, 0U );
  FD_TEST( res->bundle_err==FD_BAM_BUNDLE_ERR_DESER && res->deser_index==1U );
  after_frag( h->ctx, 0UL, 0UL, 500UL, sz, 0UL, 0UL, &other->stem );
  FD_TEST( test_pack_tile_result_cnt( h )==2UL );
  FD_TEST( h->ctx->bam_work_cnt==1UL && h->ctx->bam_work[ 0 ].seq_id==412U );

  /* after_frag answers a complete batch for a closed slot */
  h->ctx->bam_min_admission_slot = 601UL;
  sz = test_pack_tile_prepare_bam_resolv_frag( h, buf, payload, payload_sz, 413U, 0U, 0U, 600UL, 0U, 1U, 0, 500UL, 83U );
  during_frag( h->ctx, 0UL, 0UL, 500UL, 0UL, sz, 0UL );
  FD_TEST( test_pack_tile_result_cnt( h )==2UL );
  after_frag( h->ctx, 0UL, 0UL, 500UL, sz, 0UL, 0UL, &other->stem );
  FD_TEST( test_pack_tile_result_cnt( h )==3UL );
  test_pack_tile_assert_last_result( h, 413U, 600UL, 1U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );

  for( ulong i=0UL; i<4UL; i++ ) FD_TEST( !other->seqs[ i ] );
  test_pack_tile_out_delete( other );
  test_pack_tile_harness_delete( h );
  free( pack_mem );
}

/* Drive the actual Pack callbacks with a real two-worker pack and distinct
   executor links.  The other tile tests retain their small fake Pack. */
typedef struct {
  test_pack_tile_harness_t h[1];
  fd_rng_t rng[1];
  void * pack_mem;
  void * exec_dcache_mem[2];
  void * poh_dcache_mem;
  ulong status;
  ulong generation;
  ulong busy[2];
} test_pack_callbacks_t;

static fd_pack_ctx_t *
test_pack_callbacks_new( test_pack_callbacks_t * e,
                         int                     strategy ) {
  fd_memset( e, 0, sizeof(*e) );
  test_pack_tile_harness_new( e->h );
  fd_pack_ctx_t * ctx = e->h->ctx;
  FD_TEST( fd_rng_join( fd_rng_new( e->rng, 0U, 0UL ) ) );
  ctx->pack = test_pack_tile_real_pack_new( TEST_PACK_TILE_BAM_WORK_CAP, 2UL, e->rng, &e->pack_mem );
  test_insert_fini_use_real_pack = test_delete_use_real_pack = test_cancel_use_real_pack = 1;
  ctx->execle_cnt = 2UL;
  ctx->execle_idle_bitset = 3UL;
  ctx->strategy = strategy;
  ctx->max_cost_per_block = FD_PACK_MAX_COST_PER_BLOCK_UPPER_BOUND; /* caps the leader's limits, as the tile config does */
  ctx->max_shreds_per_block = FD_SHRED_BLK_MAX;
  ctx->use_consumed_cus = 1; /* BAM requires consumed-CU rebates (fd_config.c) */
  e->status = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
  e->generation = 7UL<<1;
  ctx->bam_status_fseq = &e->status;
  ctx->bam_gen_fseq = &e->generation;
  ctx->bam_ownership_gen = 7U;
  ctx->bam_override_snapshot = 1;
  ctx->bam_leader_out.out_idx = ULONG_MAX;
  ctx->bam_result_out.out_idx = 2UL;
  {
    ulong data_sz = fd_dcache_req_data_sz( sizeof(fd_done_packing_t), TEST_PACK_TILE_MCACHE_DEPTH, 1UL, 1 );
    e->poh_dcache_mem = aligned_alloc( fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ) );
    FD_TEST( e->poh_dcache_mem );
    void * dc = fd_dcache_join( fd_dcache_new( e->poh_dcache_mem, data_sz, 0UL ) );
    FD_TEST( dc );
    ulong chunk0 = fd_dcache_compact_chunk0( dc, dc );
    ctx->poh_out = (fd_pack_out_ctx_t){ .out_idx=1UL, .mem=dc, .chunk0=chunk0, .chunk=chunk0,
        .wmark=fd_dcache_compact_wmark( dc, dc, sizeof(fd_done_packing_t) ) };
  }
  for( ulong i=0UL; i<2UL; i++ ) {
    ulong data_sz = fd_dcache_req_data_sz( MAX_MICROBLOCK_SZ, TEST_PACK_TILE_MCACHE_DEPTH, 1UL, 1 );
    e->exec_dcache_mem[i] = aligned_alloc( fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ) );
    FD_TEST( e->exec_dcache_mem[i] );
    void * dc = fd_dcache_join( fd_dcache_new( e->exec_dcache_mem[i], data_sz, 0UL ) );
    FD_TEST( dc );
    ulong chunk0 = fd_dcache_compact_chunk0( dc, dc );
    ctx->execle_out[i] = (fd_pack_out_ctx_t){ .out_idx=i ? 3UL : 0UL, .mem=dc,
        .chunk0=chunk0, .chunk=chunk0, .wmark=fd_dcache_compact_wmark( dc, dc, MAX_MICROBLOCK_SZ ) };
    e->busy[i] = ULONG_MAX;
    ctx->execle_current[i] = &e->busy[i];
    ctx->execle_expect[i] = 0UL;
  }
  fd_histf_new( ctx->schedule_duration, 1UL, 1000000UL );
  fd_histf_new( ctx->no_sched_duration, 1UL, 1000000UL );
  fd_histf_new( ctx->insert_duration, 1UL, 1000000UL );
  fd_histf_new( ctx->complete_duration, 1UL, 1000000UL );
  fd_pack_pacing_init( ctx->pacer, fd_tickcount(), fd_tickcount()+1000000000L, 1.0f, FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND );
  return ctx;
}

static void
test_pack_callbacks_delete( test_pack_callbacks_t * e ) {
  fd_pack_delete( fd_pack_leave( e->h->ctx->pack ) );
  fd_rng_delete( fd_rng_leave( e->rng ) );
  free( e->pack_mem );
  for( ulong i=0UL; i<2UL; i++ ) free( e->exec_dcache_mem[i] );
  free( e->poh_dcache_mem );
  test_pack_tile_harness_delete( e->h );
}

static void
test_pack_callbacks_step( test_pack_callbacks_t * e );

/* Replay sends became leader only after pack ended the previous leader
   slot, so a slot still open ends first, at its deadline in
   after_credit. */
static void
test_pack_callbacks_leader_on( test_pack_callbacks_t * e,
                               ulong                   slot,
                               int                     parent_unconfirmed ) {
  fd_pack_ctx_t * ctx = e->h->ctx;
  if( ctx->leader_slot!=ULONG_MAX ) {
    ctx->slot_end_ns = 0L;
    test_pack_callbacks_step( e );
    FD_TEST( ctx->leader_slot==ULONG_MAX );
  }
  fd_became_leader_t leader = {0};
  leader.slot = leader.bank_idx = slot;
  leader.block_height = slot;
  leader.bank_seq = slot+1000UL;
  leader.slot_start_ns = fd_log_wallclock();
  leader.slot_end_ns = leader.slot_start_ns+400000000L;
  leader.tick_duration_ns = 6250000UL;
  leader.ticks_per_slot = 64UL;
  leader.max_microblocks_in_slot = 1024UL;
  leader.limits.slot_max_cost = FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND;
  leader.limits.slot_max_write_cost_per_acct = FD_PACK_MAX_WRITE_COST_PER_ACCT_LOWER_BOUND;
  leader.limits.slot_max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK;
  leader.limits.slot_max_data_shreds = 32768UL;
  leader.limits.slot_max_v1_account_locks = MAX_TX_ACCOUNT_LOCKS_V0;
  leader.parent_unconfirmed = parent_unconfirmed;
  /* Model the bank: the cached tip configuration, with every initializer
     that landed applied, is the next slot's on-chain state. */
  leader.epoch = ctx->crank->epoch;
  *leader.bundle->config = *ctx->crank->prev_config;
  fd_memcpy( leader.bundle->tip_receiver_owner, ctx->crank->tip_receiver_owner, 32UL );
  uchar leader_buf[ sizeof(leader) ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  fd_memcpy( leader_buf, &leader, sizeof(leader) );
  ctx->in_kind[0] = IN_KIND_REPLAY;
  ctx->in[0] = (fd_pack_in_ctx_t){ .mem=fd_type_pun( leader_buf ), .chunk0=0UL, .wmark=0UL };
  during_frag( ctx, 0UL, 0UL, REPLAY_SIG_BECAME_LEADER, 0UL, sizeof(leader), 0UL );
  after_frag( ctx, 0UL, 0UL, REPLAY_SIG_BECAME_LEADER, sizeof(leader), 0UL, 0UL, &e->h->out->stem );
  /* Steps run on the real clock: keep the slot open until a test ends it. */
  ctx->slot_end_ns = leader.slot_start_ns+(long)3600e9;
  /* The tip crank is disabled here; model an initializer found in good shape. */
  if( !ctx->crank->enabled ) fd_pack_set_initializer_bundles_ready( ctx->pack );
}

static void
test_pack_callbacks_leader( test_pack_callbacks_t * e,
                            ulong                   slot ) {
  test_pack_callbacks_leader_on( e, slot, 0 );
}

static void
test_pack_callbacks_insert_with_payer( test_pack_callbacks_t * e,
                            uint                    seq_id,
                            ulong                   target_slot,
                            int                     revert,
                            ulong                   reference_block_height,
                            uchar                   payer_seed ) {
  fd_txn_p_t invalid[1], txn[1];
  test_pack_tile_make_d18_poc_txns( invalid, txn );
  test_pack_tile_fill_sig( txn->payload+1UL, (uchar)seq_id );
  txn->payload[ TXN(txn)->acct_addr_off ] ^= payer_seed;
  uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong leader_slot = e->h->ctx->leader_slot;
  ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, txn->payload, txn->payload_sz, FD_TXN_M_TPU_SOURCE_BAM, reference_block_height );
  e->h->ctx->leader_slot = leader_slot;
  fd_txn_m_t * m = (fd_txn_m_t *)resolved;
  m->bam.max_schedule_slot = target_slot;
  m->bam.seq_id = seq_id;
  m->bam.scheduler_gen = 9U;
  m->bam.ownership_gen = e->h->ctx->bam_ownership_gen;
  m->bam.txn_cnt = 1U;
  m->bam.revert_on_error = !!revert;
  m->block_engine.bundle_id = revert ? (ulong)seq_id+1UL : 0UL;
  m->block_engine.bundle_txn_cnt = revert ? 1UL : 0UL;
  during_frag( e->h->ctx, 0UL, 0UL, reference_block_height, 0UL, sz, 0UL );
  after_frag( e->h->ctx, 0UL, 0UL, reference_block_height, sz, 0UL, 0UL, &e->h->out->stem );
}

static void
test_pack_callbacks_insert_at( test_pack_callbacks_t * e,
                               uint                    seq_id,
                               ulong                   target_slot,
                               int                     revert,
                               ulong                   reference_block_height ) {
  test_pack_callbacks_insert_with_payer( e, seq_id, target_slot, revert, reference_block_height, (uchar)seq_id );
}

static void
test_pack_callbacks_insert( test_pack_callbacks_t * e,
                            uint                    seq_id,
                            ulong                   target_slot,
                            int                     revert ) {
  test_pack_callbacks_insert_at( e, seq_id, target_slot, revert, 100UL );
}

static void
test_pack_callbacks_step( test_pack_callbacks_t * e ) {
  e->h->ctx->skip_cnt = 0L;
  int poll=1, busy=0;
  after_credit( e->h->ctx, &e->h->out->stem, &poll, &busy );
}

static ulong
test_pack_callbacks_dispatch_count( test_pack_callbacks_t const * e ) {
  return e->h->out->seqs[0]+e->h->out->seqs[3];
}

static fd_txn_e_t const *
test_pack_callbacks_output( test_pack_callbacks_t const * e,
                            ulong                         ordinal,
                            fd_microblock_execle_trailer_t const ** trailer ) {
  /* These fixtures dispatch one transaction per fragment.  Locate the
     global Pack index across the two executor rings. */
  for( ulong worker=0UL; worker<2UL; worker++ ) {
    ulong idx = worker ? 3UL : 0UL;
    for( ulong seq=0UL; seq<e->h->out->seqs[idx]; seq++ ) {
      fd_frag_meta_t const * m = &e->h->out->mcaches[idx][fd_mcache_line_idx( seq, TEST_PACK_TILE_MCACHE_DEPTH )];
      fd_txn_e_t const * txns = fd_chunk_to_laddr_const( e->h->ctx->execle_out[worker].mem, m->chunk );
      ulong count = (m->sz-sizeof(**trailer))/sizeof(fd_txn_e_t);
      *trailer = (fd_microblock_execle_trailer_t const *)(txns+count);
      if( (*trailer)->microblock_idx==ordinal ) return txns;
    }
  }
  FD_LOG_ERR(( "missing Pack output %lu", ordinal ));
}

/* The pack tile's end of slot (end_slot, which calls the BAM hook first).
   No-op when not leader. */
static void
test_pack_tile_finish_leader_slot( test_pack_callbacks_t * e,
                                   char const *            reason ) {
  fd_pack_ctx_t * ctx = e->h->ctx;
  if( FD_UNLIKELY( ctx->leader_slot==ULONG_MAX ) ) return;
  end_slot( ctx, &e->h->out->stem, fd_tickcount(), FD_PACK_END_SLOT_REASON_TIME, reason );
}

/* As upstream, a Block Engine bundle still assembling when a leader slot
   ends keeps assembling and is inserted once complete. */
static void
test_pack_tile_block_engine_bundle_straddles_slot_end( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  e->status = 0UL;
  ctx->bam_override_snapshot = 0;
  fd_txn_p_t invalid_txn[1], valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );
  ulong partial_before = FD_MCNT_GET( PACK, TXN_DROPPED_PARTIAL_BUNDLE );
  for( uchar i=0U; i<2U; i++ ) {
    uchar resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
    ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved_buf, valid_txn->payload,
                                                   valid_txn->payload_sz, FD_TXN_M_TPU_SOURCE_BUNDLE, 100UL );
    fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
    txnm->block_engine.bundle_id      = 77UL;
    txnm->block_engine.bundle_txn_cnt = 2UL;
    test_pack_tile_fill_sig( fd_txn_m_payload( txnm )+1UL, (uchar)( 70U+i ) );
    if( i ) test_pack_tile_finish_leader_slot( e, "straddle" );
    during_frag( ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
    after_frag( ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &e->h->out->stem );
    FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==2UL*i );
  }
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_PARTIAL_BUNDLE )==partial_before );
  test_pack_callbacks_delete( e );
}

static void
test_pack_tile_bam_target_slot_callbacks( void ) {
  for( int strategy=FD_PACK_STRATEGY_PERF; strategy<=FD_PACK_STRATEGY_BALANCED; strategy++ )
  for( int revert=0; revert<2; revert++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, strategy );
    test_pack_callbacks_leader( e, 104UL );
    /* As in jito-solana, a future target is ready in the current slot. */
    test_pack_callbacks_insert( e, 41U, 105UL, revert );
    FD_TEST( ctx->bam_current_slot_has_bam_work );
    test_pack_callbacks_insert( e, 42U, 104UL, revert );
    FD_TEST( ctx->bam_work_cnt==2UL );
    test_pack_callbacks_step( e );
    test_pack_callbacks_step( e );
    /* Dispatch retires each batch from tracking. */
    FD_TEST( test_pack_callbacks_dispatch_count( e )==2UL && !ctx->bam_work_cnt );
    FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==2UL );
    for( ulong i=0UL; i<2UL; i++ ) {
      fd_microblock_execle_trailer_t const * trailer;
      fd_txn_e_t const * txn = test_pack_callbacks_output( e, i, &trailer );
      FD_TEST( txn->bam.seq_id==(uint)(41UL+i) && txn->bam.revert_on_error==(uchar)revert );
      FD_TEST( trailer->bank_idx==104UL && trailer->bank_seq==1104UL );
    }

    /* Leader start finds no dispatched work to answer. */
    test_pack_callbacks_leader( e, 105UL );
    FD_TEST( ctx->bam_min_admission_slot==105UL && !ctx->bam_work_cnt );
    FD_TEST( !test_pack_tile_result_cnt( e->h ) );

    test_pack_callbacks_insert( e, 45U, ULONG_MAX, revert );
    FD_TEST( !ctx->bam_work_cnt && test_pack_tile_result_cnt( e->h )==1UL );
    test_pack_tile_assert_last_result( e->h, 45U, ULONG_MAX, 1U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );

    /* A backward leader slot is below the closed-slot floor, so even a
       future target stays pending. */
    test_pack_callbacks_leader( e, 104UL );
    test_pack_callbacks_insert( e, 46U, 106UL, revert );
    FD_TEST( ctx->bam_work_cnt==1UL );
    e->busy[0] = ctx->execle_expect[0];
    e->busy[1] = ctx->execle_expect[1];
    for( ulong j=0UL; j<8UL; j++ ) test_pack_callbacks_step( e );
    FD_TEST( !ctx->drain_execle && ctx->execle_idle_bitset==3UL );
    FD_TEST( test_pack_callbacks_dispatch_count( e )==2UL && ctx->bam_work_cnt==1UL );
    test_pack_callbacks_delete( e );
  }
}

static void
test_pack_tile_bam_secondary_callbacks( void ) {
  for( int revert=0; revert<2; revert++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    test_pack_callbacks_leader( e, 104UL );
    test_pack_callbacks_insert( e, 51U, 104UL, revert );
    test_pack_callbacks_insert( e, 52U, 104UL, revert );
    /* As in jito-solana, while the tip crank is enabled no BAM work is
       dispatched (or cranked) without a builder, even in [Ready]. */
    ctx->crank->enabled = 1;
    ulong cancels = test_bundle_cancel_call_cnt;
    for( int i=0; i<4; i++ ) test_pack_callbacks_step( e );
    FD_TEST( ctx->execle_idle_bitset==3UL && !test_pack_callbacks_dispatch_count( e ) );
    ctx->crank->enabled = 0;
    test_pack_callbacks_step( e );
    FD_TEST( ctx->execle_idle_bitset==2UL );
    test_pack_callbacks_step( e );
    FD_TEST( !ctx->execle_idle_bitset && !ctx->bam_work_cnt );
    FD_TEST( ctx->pack_idx==2U && test_pack_callbacks_dispatch_count( e )==2UL );
    FD_TEST( e->h->out->seqs[0]==1UL && e->h->out->seqs[3]==1UL );
    FD_TEST( test_bundle_cancel_call_cnt==cancels );
    FD_TEST( !ctx->crank->ib_inserted && !ctx->bam_ib_associated );
    FD_TEST( !ctx->crank->metrics[0] && !ctx->crank->metrics[1] && !ctx->crank->metrics[2] && !ctx->crank->metrics[3] );
    for( ulong i=0UL; i<2UL; i++ ) {
      fd_microblock_execle_trailer_t const * trailer;
      fd_txn_e_t const * txn = test_pack_callbacks_output( e, i, &trailer );
      FD_TEST( txn->bam.seq_id==(uint)(51UL+i) && trailer->pack_idx==(uint)i );
      FD_TEST( trailer->is_bundle==(uchar)revert && trailer->bank_idx==104UL );
    }
    e->busy[1] = ctx->execle_expect[1];
    for( int i=0; i<2; i++ ) test_pack_callbacks_step( e );
    FD_TEST( ctx->execle_idle_bitset==2UL && ctx->pack_idx==2U );
    test_pack_callbacks_delete( e );
  }
}

static void
test_pack_tile_bam_conflict_lookahead_callbacks( void ) {
  for( int revert=0; revert<2; revert++ )
  for( int scenario=0; scenario<7; scenario++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    test_pack_callbacks_leader( e, 104UL );
    test_pack_callbacks_insert_with_payer( e, 81U, 104UL, revert, 100UL, 11U );
    test_pack_callbacks_step( e );
    FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL && ctx->execle_idle_bitset==2UL );
    test_pack_callbacks_insert_with_payer( e, 82U, scenario==1 ? 105UL : 104UL, revert, 100UL, 11U );
    test_pack_callbacks_insert_with_payer( e, 83U, scenario==2 ? 105UL : 104UL, revert, 100UL, scenario==6 ? 11U : 12U );
    if( scenario==1 || scenario==2 )
      FD_TEST( ctx->bam_work_cnt==2UL && !test_pack_tile_result_cnt( e->h ) );
    /* Readiness for each skipped/selected batch comes from its own sidecar. */
    for( ulong i=0UL; i<ctx->bam_work_cnt; i++ ) {
      pack_bam_work_t * w = &ctx->bam_work[i];
      if( w->seq_id==83U && scenario==3 ) w->scheduler_gen++;
      if( w->seq_id==83U && scenario==4 ) w->txn_cnt++;
    }
    if( scenario==5 ) ctx->bam_override_snapshot = 0;
    if( scenario==5 ) e->status = 0UL;
    for( ulong i=0UL; i<4UL; i++ ) test_pack_callbacks_step( e );
    /* As in jito-solana, a future target (scenarios 1 and 2) is ready. */
    ulong expected = scenario<=2 ? 2UL : 1UL;
    FD_TEST( test_pack_callbacks_dispatch_count( e )==expected );
    /* A normal snapshot (scenario 5) retires the pending work. */
    FD_TEST( ctx->bam_work_cnt==(scenario==5 ? 0UL : 3UL-expected) );
    FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==expected );
    if( scenario<=2 ) {
      fd_microblock_execle_trailer_t const * trailer;
      fd_txn_e_t const * txn = test_pack_callbacks_output( e, 1UL, &trailer );
      FD_TEST( txn->bam.seq_id==83U && trailer->bank_idx==104UL );
      FD_TEST( trailer->is_bundle==(uchar)revert && ctx->pack_idx==2U );
      FD_TEST( ctx->bam_work_cnt==1UL );
      /* B keeps its original ordering behind A despite C's dispatch. */
      e->busy[0] = ctx->execle_expect[0];
      for( ulong i=0UL; i<4UL; i++ ) test_pack_callbacks_step( e );
      FD_TEST( test_pack_callbacks_dispatch_count( e )==3UL );
      txn = test_pack_callbacks_output( e, 2UL, &trailer );
      FD_TEST( txn->bam.seq_id==82U && trailer->bank_idx==104UL );
    }
    test_pack_callbacks_delete( e );
  }
}

/* With a real Pack, a duplicate of pending work is rejected
   CONTAINER_FULL unless it is a same-sequence resend, which replaces
   the work.  Once dispatched, the batch is untracked and Pack no longer
   holds it, so a duplicate of either kind is inserted without a
   result. */
static void
test_pack_tile_bam_duplicate_callbacks( void ) {
  for( int revert=0; revert<2; revert++ )
  for( int cross_seq=0; cross_seq<2; cross_seq++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    /* (uchar)297==41, so both seq_ids insert the same transaction */
    uint dup_seq_id = cross_seq ? 297U : 41U;
    test_pack_callbacks_leader( e, 104UL );
    test_pack_callbacks_insert( e, 41U, 104UL, revert );
    FD_TEST( ctx->bam_work_cnt==1UL && fd_pack_avail_txn_cnt( ctx->pack )==1UL );
    uchar sig[ sizeof(fd_ed25519_sig_t) ];
    fd_memcpy( sig, ctx->bam_work[ 0 ].sig[ 0 ], sizeof(sig) );

    test_pack_callbacks_insert( e, dup_seq_id, 104UL, revert );
    FD_TEST( ctx->bam_work_cnt==1UL && ctx->bam_work[ 0 ].seq_id==41U );
    FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==1UL );
    FD_TEST( test_pack_tile_result_cnt( e->h )==(ulong)cross_seq );
    if( cross_seq ) test_pack_tile_assert_last_result( e->h, 297U, 104UL, 1U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );
    ulong results = test_pack_tile_result_cnt( e->h );

    test_pack_callbacks_step( e );
    FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL );
    FD_TEST( !ctx->bam_work_cnt && !fd_pack_avail_txn_cnt( ctx->pack ) );
    ulong cancels = test_bundle_cancel_call_cnt;
    ulong deletes = test_delete_call_cnt;
    test_pack_callbacks_insert( e, dup_seq_id, 104UL, revert );
    FD_TEST( test_pack_tile_result_cnt( e->h )==results );
    FD_TEST( test_bundle_cancel_call_cnt==cancels );
    FD_TEST( test_delete_call_cnt==deletes );
    FD_TEST( ctx->bam_work_cnt==1UL && ctx->bam_work[ 0 ].seq_id==dup_seq_id );
    FD_TEST( !memcmp( ctx->bam_work[ 0 ].sig[ 0 ], sig, sizeof(sig) ) );
    FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==1UL );
    FD_TEST( fd_pack_contains_bam_bundle( ctx->pack, (fd_ed25519_sig_t const *)(void const *)sig, dup_seq_id, 9U, 1 ) );
    FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==1UL );
    FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_ACCEPTED_IDX ]==3UL-(ulong)cross_seq );
    FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_REJECTED_PRE_PENDING_IDX ]==(ulong)cross_seq );
    test_pack_callbacks_delete( e );
  }
}

static void
test_pack_tile_bam_ordinal_wrap_retires_every_dispatched_batch( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_insert( e, 42U, 200UL, 0 );

  /* Buffer future work before leadership while a second batch is replaced by
     same-identity resends.  BAM deliberately bypasses prepack signature
     deduplication, and replacing the second batch never empties Pack's
     bundle treap.  Prepare its resolved bytes once for the resend loop. */
  fd_txn_p_t invalid[1], txn[1];
  test_pack_tile_make_d18_poc_txns( invalid, txn );
  test_pack_tile_fill_sig( txn->payload+1UL, 43U );
  txn->payload[ TXN(txn)->acct_addr_off ] ^= 43U;
  uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, txn->payload, txn->payload_sz,
                                                FD_TXN_M_TPU_SOURCE_BAM, 100UL );
  ctx->leader_slot = ULONG_MAX;
  fd_txn_m_t * m = (fd_txn_m_t *)resolved;
  m->bam.max_schedule_slot = 200UL;
  m->bam.seq_id = 43U;
  m->bam.scheduler_gen = 9U;
  m->bam.ownership_gen = ctx->bam_ownership_gen;
  m->bam.txn_cnt = 1U;

  /* BUNDLE_N in fd_pack.c is 311843.  Together with the retained first
     insertion, these resends cross its relative bundle ordinal wrap. */
  for( ulong i=0UL; i<311843UL; i++ ) {
    during_frag( ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
    after_frag( ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &e->h->out->stem );
    if( !(i & 1023UL) ) test_pack_callbacks_step( e );
  }
  FD_TEST( !test_pack_callbacks_dispatch_count( e ) );
  FD_TEST( ctx->bam_work_cnt==2UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==2UL && !test_pack_tile_result_cnt( e->h ) );

  test_pack_callbacks_leader( e, 200UL );
  for( int i=0; i<4 && (ctx->drain_execle || fd_pack_avail_txn_cnt( ctx->pack )); i++ )
    test_pack_callbacks_step( e );
  FD_TEST( !fd_pack_avail_txn_cnt( ctx->pack ) && !ctx->bam_work_cnt );
  FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==2UL );

  /* Renumbering preserves distinct singleton batches in their original
     FIFO order, and each leaves tracking when dispatched.  Pack emptied
     in two microblocks, so each carries one transaction. */
  FD_TEST( test_pack_callbacks_dispatch_count( e )==2UL );
  fd_ed25519_sig_t signatures[2];
  for( ulong i=0UL; i<2UL; i++ ) {
    fd_microblock_execle_trailer_t const * trailer;
    fd_txn_e_t const * out = test_pack_callbacks_output( e, i, &trailer );
    FD_TEST( out->bam.seq_id==42U+i && out->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM && !out->bam.batch_idx );
    fd_memcpy( signatures[i], fd_txn_get_signatures( TXN(out->txnp), out->txnp->payload ), sizeof(fd_ed25519_sig_t) );
    FD_TEST( pack_tile_bam_work_find( ctx, signatures[i], NULL )==ctx->bam_work_cnt );
  }
  /* Their execution reaches pack with nothing left to answer. */
  for( ulong i=0UL; i<2UL; i++ ) test_pack_tile_send_txn_executed( e->h, signatures[i] );
  FD_TEST( !ctx->bam_work_cnt && !test_pack_tile_result_cnt( e->h ) );
  FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==2UL );
  test_pack_callbacks_delete( e );
}

/* Exercise both old slot-age eviction sites with actual pack storage, and
   keep pending work across unrelated newer resolver observations.  Such
   observations must not advance BAM's target-slot admission floor. */
static void
test_pack_tile_insert_pending_single( fd_pack_t *       pack,
                                      fd_txn_p_t const * txnp,
                                      ulong             reference_block_height ) {
  fd_txn_e_t * slot = fd_pack_insert_txn_init( pack );
  *slot->txnp = *txnp;
  ulong deleted;
  FD_TEST( fd_pack_insert_txn_fini( pack, slot, reference_block_height, &deleted )>=0 && !deleted );
}

/* Resolver reference progress and leader entry are the two tile-owned
   retention clocks.  A signed nonce and BAM batch must survive both, while
   ordinary work immediately below each cutoff leaves the real Pack heap. */
static void
test_pack_tile_retention_callbacks( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  fd_txn_p_t invalid[1], ordinary[1], nonce[1];
  test_pack_tile_make_d18_poc_txns( invalid, ordinary );
  test_pack_tile_make_d26_poc_txn( nonce, 1 );

  test_pack_callbacks_insert_at( e, 88U, 501UL, 0, 10UL );
  FD_TEST( ctx->bam_work_cnt==1UL );
  test_pack_tile_insert_pending_single( ctx->pack, nonce, 99UL );
  test_pack_tile_insert_pending_single( ctx->pack, ordinary, 239UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==3UL );

  uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, ordinary->payload,
                                                  ordinary->payload_sz, FD_TXN_M_TPU_SOURCE_QUIC, 400UL );
  ctx->leader_slot = ULONG_MAX;
  ulong expired_before = FD_MCNT_GET( PACK, TXN_DROPPED_EXPIRED );
  during_frag( ctx, 0UL, 0UL, 400UL, 0UL, sz, 0UL );
  after_frag( ctx, 0UL, 0UL, 400UL, sz, 0UL, 0UL, &e->h->out->stem );
  FD_TEST( ctx->highest_observed_block_height==400UL && ctx->leader_slot==ULONG_MAX );
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_EXPIRED )==expired_before+1UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==2UL && ctx->bam_work_cnt==1UL );

  test_pack_tile_insert_pending_single( ctx->pack, ordinary, 340UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==3UL );
  test_pack_callbacks_leader( e, 501UL );
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_EXPIRED )==expired_before+2UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==2UL && ctx->bam_work_cnt==1UL );
  FD_TEST( fd_pack_delete_transaction( ctx->pack,
             fd_txn_get_signatures( TXN(nonce), nonce->payload ) )==1UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==1UL );
  FD_TEST( fd_pack_contains_bam_bundle( ctx->pack,
             (fd_ed25519_sig_t const *)(void const *)ctx->bam_work[0].sig[0], 88U, 9U, 1 ) );
  test_pack_callbacks_delete( e );
}

static void
test_pack_tile_bam_blockhash_height_is_not_validity( void ) {
  for( int revert=0; revert<2; revert++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    FD_TEST( ctx->leader_slot==ULONG_MAX );
    test_pack_callbacks_insert_at( e, 71U, 400UL, revert, 10UL );
    FD_TEST( ctx->bam_work_cnt==1UL );
    test_pack_callbacks_insert_at( e, 72U, 400UL, revert, 1000UL );
    FD_TEST( ctx->highest_observed_block_height==1000UL );
    FD_TEST( ctx->leader_slot==ULONG_MAX );
    FD_TEST( ctx->bam_work_cnt==2UL );
    FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==2UL );
    FD_TEST( !test_pack_tile_result_cnt( e->h ) );
    /* Same observed history, actual execution bank at slot 400.  The
       old known hash and unknown-hash fallback must both survive. */
    test_pack_callbacks_leader( e, 400UL );
    FD_TEST( ctx->bam_work_cnt==2UL );
    FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==2UL );
    test_pack_callbacks_insert_at( e, 73U, 400UL, revert, 0UL );
    FD_TEST( ctx->bam_work_cnt==3UL );
    FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==3UL );
    FD_TEST( !test_pack_tile_result_cnt( e->h ) );
    test_pack_callbacks_step( e );
    FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL );
    fd_microblock_execle_trailer_t const * trailer;
    fd_txn_e_t const * txn = test_pack_callbacks_output( e, 0UL, &trailer );
    FD_TEST( txn->bam.seq_id==71U );
    FD_TEST( trailer->bank_idx==400UL );
    /* Closing the actual target still retires all unscheduled members. */
    test_pack_tile_finish_leader_slot( e, "test" );
    FD_TEST( ctx->bam_min_admission_slot==401UL );
    FD_TEST( !ctx->bam_work_cnt );
    FD_TEST( !fd_pack_avail_txn_cnt( ctx->pack ) );
    FD_TEST( test_pack_tile_result_cnt( e->h )==2UL );
    uint seq_id0 = test_pack_tile_result( e->h, 0UL )->seq_id;
    FD_TEST( seq_id0==72U || seq_id0==73U );
    test_pack_tile_assert_result( test_pack_tile_result( e->h, 0UL ), seq_id0,     400UL, 1U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );
    test_pack_tile_assert_result( test_pack_tile_result( e->h, 1UL ), 145U-seq_id0, 400UL, 1U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );
    test_pack_callbacks_delete( e );
  }
}

static void
test_pack_tile_bam_closed_admission_callbacks( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  ctx->highest_observed_block_height = 100UL;
  test_pack_tile_finish_leader_slot( e, "test" );
  FD_TEST( ctx->bam_min_admission_slot==105UL && ctx->leader_slot==ULONG_MAX );
  test_pack_callbacks_insert( e, 61U, 104UL, 0 );
  FD_TEST( !ctx->bam_work_cnt && test_pack_tile_result_cnt( e->h )==1UL );
  test_pack_tile_assert_last_result( e->h, 61U, 104UL, 1U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );
  test_pack_callbacks_insert( e, 62U, 105UL, 1 );
  FD_TEST( ctx->bam_work_cnt==1UL );
  FD_TEST( ctx->highest_observed_block_height==100UL );
  /* Scheduling floors remain authoritative even though observed hash
     slots no longer constrain validity.  Unknown current slots are explicit. */
  FD_TEST( pack_tile_bam_target_expired( ctx, 104UL ) );
  FD_TEST( !pack_tile_bam_target_expired( ctx, 105UL ) );
  ulong closed_outputs = e->h->out->seqs[1];
  test_pack_tile_finish_leader_slot( e, "unknown" );
  FD_TEST( ctx->bam_min_admission_slot==105UL && e->h->out->seqs[1]==closed_outputs );
  /* An unexpected backward bank does not reopen the closed slot. */
  test_pack_callbacks_leader( e, 103UL );
  test_pack_callbacks_insert( e, 63U, 104UL, 0 );
  FD_TEST( ctx->bam_work_cnt==1UL && ctx->bam_min_admission_slot==105UL );
  /* Skip the target: rejection retains its original slot. */
  test_pack_callbacks_leader( e, 106UL );
  FD_TEST( !ctx->bam_work_cnt );
  FD_TEST( !test_pack_callbacks_dispatch_count( e ) );
  test_pack_callbacks_delete( e );
}

/* Results do not wait for after_credit.  A result decided while pack
   skips and drains after_credit is already on the link, and a skipping
   after_credit then publishes nothing, also after a second result. */
static void
test_pack_tile_bam_results_publish_while_skipping( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  test_pack_tile_finish_leader_slot( e, "skip" );
  FD_TEST( ctx->drain_execle && ctx->bam_min_admission_slot==105UL );
  ctx->execle_idle_bitset = 0UL;
  ctx->skip_cnt = 100L;
  for( uint i=0U; i<2U; i++ ) {
    ulong results = test_pack_tile_result_cnt( e->h );
    test_pack_callbacks_insert( e, 70U+i, 104UL, 0 );
    FD_TEST( test_pack_tile_result_cnt( e->h )==results+1UL );
    FD_TEST( test_pack_tile_assert_last_result( e->h, 70U+i, 104UL, 1U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U )->scheduler_gen==9U );
    int poll=1, busy=0;
    after_credit( ctx, &e->h->out->stem, &poll, &busy );
    FD_TEST( test_pack_tile_result_cnt( e->h )==results+1UL );
    FD_TEST( ctx->drain_execle && ctx->skip_cnt==99L-(long)i );
    FD_TEST( !test_pack_callbacks_dispatch_count( e ) );
  }
  test_pack_callbacks_delete( e );
}

static void
test_pack_callbacks_initializer( test_pack_callbacks_t * e,
                                  uchar                   seed ) {
  fd_pack_ctx_t * ctx = e->h->ctx;
  fd_txn_e_t * bundle[1];
  FD_TEST( fd_pack_insert_bundle_init( ctx->pack, bundle, 1UL )==bundle );
  fd_txn_p_t invalid[1];
  test_pack_tile_make_d18_poc_txns( invalid, bundle[0]->txnp );
  test_pack_tile_fill_sig( bundle[0]->txnp->payload+1UL, seed );
  bundle[0]->txnp->payload[ TXN(bundle[0]->txnp)->acct_addr_off ] ^= seed;
  bundle[0]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
  fd_memcpy( ctx->crank->last_sig, bundle[0]->txnp->payload+1UL, sizeof(fd_ed25519_sig_t) );
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( ctx->pack, bundle, 1UL, 100UL,
              FD_PACK_IB_TYPE_BAM, NULL, &deleted )>=0 );
  ctx->crank->enabled = 1;
  ctx->crank->ib_inserted = 1;
  ctx->bam_ib_associated = 1;
  ctx->bam_fee_meta->commission_pubkey->b[0] = 1U; /* BAM work needs a builder */
  fd_memset( ctx->bam_prev_config_before_ib, 0x11, sizeof(*ctx->bam_prev_config_before_ib) );
  fd_memset( ctx->crank->prev_config,           0x22, sizeof(*ctx->crank->prev_config) );
}

static void
test_pack_tile_bam_initializer_generation_callbacks( void ) {
  /* Queued, deferred, dispatched/success, dispatched/failure, and slot close.
     Override stays continuously active for every handoff. */
  for( int scenario=0; scenario<5; scenario++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    test_pack_callbacks_leader( e, 104UL );
    test_pack_callbacks_insert( e, 81U, 104UL, 1 );
    test_pack_callbacks_initializer( e, 80U );
    ulong old_hint;
    FD_TEST( fd_pack_peek_bundle_candidate( ctx->pack, 1, &old_hint, NULL ) );
    FD_TEST( fd_pack_contains_initializer_bundle( ctx->pack,
                 (fd_ed25519_sig_t const *)ctx->crank->last_sig, 1 ) );
    if( scenario==1 ) {
      fd_pack_limits_t limits[1];
      fd_pack_get_block_limits( ctx->pack, NULL, limits );
      ulong old_bytes = limits->max_data_bytes_per_block;
      /* Enough bytes for the scheduler's minimum-transaction guard, but
         too few for this 223-byte initializer plus its microblock header. */
      limits->max_data_bytes_per_block = 48UL+FD_TXN_MIN_SERIALIZED_SZ;
      fd_pack_set_block_limits( ctx->pack, limits );
      fd_txn_e_t output[FD_PACK_MAX_TXN_PER_BUNDLE];
      for( ulong j=0UL; j<128UL; j++ ) {
        ulong hint;
        fd_pack_peek_bundle_candidate( ctx->pack, 1, &hint, NULL );
        FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( ctx->pack, CUS_PER_MICROBLOCK, 0UL,
                    FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BAM_READY, hint, NULL, NULL, output ) );
      }
      ulong deferred_hint;
      FD_TEST( !fd_pack_peek_bundle_candidate( ctx->pack, 1, &deferred_hint, NULL ) );
      FD_TEST( fd_pack_contains_initializer_bundle( ctx->pack,
                   (fd_ed25519_sig_t const *)ctx->crank->last_sig, 1 ) );
      limits->max_data_bytes_per_block = old_bytes;
      fd_pack_set_block_limits( ctx->pack, limits );
    }
    if( scenario==2 || scenario==3 ) {
      test_pack_callbacks_step( e );
      FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL );
      FD_TEST( !fd_pack_contains_initializer_bundle( ctx->pack,
                   (fd_ed25519_sig_t const *)ctx->crank->last_sig, 1 ) );
    }
    if( scenario==4 ) {
      test_pack_tile_finish_leader_slot( e, "initializer-close" );
      FD_TEST( !ctx->bam_ib_associated && !ctx->crank->ib_inserted && !fd_pack_avail_txn_cnt( ctx->pack ) );
      FD_TEST( !memcmp( ctx->crank->prev_config, ctx->bam_prev_config_before_ib,
                       sizeof(*ctx->crank->prev_config) ) );
      test_pack_callbacks_delete( e );
      continue;
    }
    fd_bundle_crank_tip_payment_config_t expected = *ctx->crank->prev_config;
    e->generation = (8UL<<1) | 1UL;
    /* after_credit applies the handoff before it schedules, even when the
       generation changed after this iteration's before_credit. */
    test_pack_callbacks_step( e );
    FD_TEST( e->generation==(8UL<<1) && ctx->bam_ownership_gen==8U );
    FD_TEST( test_pack_callbacks_dispatch_count( e )==(ulong)( scenario>=2 ) );
    FD_TEST( e->status==FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE && ctx->bam_override_snapshot );
    FD_TEST( !ctx->bam_work_cnt );
    if( scenario<2 ) {
      FD_TEST( !fd_pack_avail_txn_cnt( ctx->pack ) && !ctx->bam_ib_associated && !ctx->crank->ib_inserted );
      FD_TEST( !memcmp( ctx->crank->prev_config, ctx->bam_prev_config_before_ib, sizeof(expected) ) );
    } else {
      FD_TEST( !memcmp( ctx->crank->prev_config, &expected, sizeof(expected) ) );
      FD_TEST( !ctx->bam_ib_associated );
    }
    test_pack_callbacks_insert( e, 82U, 104UL, 0 );
    if( scenario==2 || scenario==3 ) {
      test_pack_callbacks_step( e );
      FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL && ctx->bam_work_cnt==1UL );
      /* Only the real initializer rebate releases Pending.  As in
         jito-solana, Failed blocks BAM work for the rest of the slot. */
      ctx->rebate->rebate->ib_result = scenario==2 ? 1 : 2;
      ctx->in_kind[0] = IN_KIND_EXECLE;
      after_frag( ctx, 0UL, 0UL, ctx->leader_bank_seq, 0UL, 0UL, 0UL, &e->h->out->stem );
    }
    /* The handoff removed the queued initializer; model a crank that found
       the tip configuration in good shape. */
    if( scenario<2 ) fd_pack_set_initializer_bundles_ready( ctx->pack );
    test_pack_callbacks_step( e );
    if( scenario==3 ) {
      FD_TEST( ctx->bam_work_cnt==1UL );
      FD_TEST( !ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ] );
      test_pack_callbacks_delete( e );
      continue;
    }
    FD_TEST( !ctx->bam_work_cnt );
    FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_SCHEDULED_IDX ]==1UL );
    fd_microblock_execle_trailer_t const * trailer;
    fd_txn_e_t const * txn = test_pack_callbacks_output( e, (ulong)(scenario>=2), &trailer );
    FD_TEST( txn->bam.seq_id==82U && trailer->bank_idx==104UL );
    test_pack_callbacks_delete( e );
  }
}

static void
test_pack_tile_bam_readiness_identity_and_mode( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  test_pack_callbacks_insert( e, 91U, 104UL, 0 );
  /* A normal snapshot retires buffered BAM work before initializer
     selection, so it never becomes a normal-mode initializer.  Invalid
     on-chain config exposes attempts before signing. */
  ctx->crank->enabled = 1;
  ctx->bam_fee_meta->commission_pubkey->b[0] = 1U;
  ctx->crank->gen->configured_epoch = ctx->crank->epoch;
  e->status = 0UL;
  ulong cancel_before = test_bundle_cancel_call_cnt;
  test_pack_callbacks_step( e );
  FD_TEST( !test_pack_callbacks_dispatch_count( e ) && !ctx->crank->ib_inserted && test_bundle_cancel_call_cnt==cancel_before );
  FD_TEST( !ctx->crank->metrics[2] && !ctx->bam_work_cnt );
  e->status = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
  ctx->bam_override_snapshot = 1;
  test_pack_callbacks_insert( e, 91U, 104UL, 0 );
  ulong hint;
  fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( ctx->pack, 1, &hint, NULL );
  FD_TEST( candidate && pack_tile_bam_candidate_ready( ctx, candidate )==1 );
  /* Retirement leaves normal mode no BAM work to see, so these only fail
     closed: no readiness, and no normal initializer from BAM metadata. */
  ctx->bam_override_snapshot = 0;
  FD_TEST( !pack_tile_bam_candidate_ready( ctx, candidate ) );
  ctx->bam_override_snapshot = 1;
  block_builder_info_t top_meta[1] = {{ .is_bam=1 }};
  int bam_ready = 1;
  FD_TEST( !pack_tile_bam_crank_meta( ctx, top_meta, 0, &bam_ready, 0L ) && bam_ready==1 );
  top_meta->is_bam = 0;
  FD_TEST( pack_tile_bam_crank_meta( ctx, top_meta, 0, &bam_ready, 0L )==top_meta && !bam_ready );
  ctx->bam_work[0].scheduler_gen++;
  FD_TEST( !pack_tile_bam_candidate_ready( ctx, candidate ) );
  test_pack_callbacks_step( e );
  FD_TEST( !test_pack_callbacks_dispatch_count( e ) );
  ctx->bam_work[0].scheduler_gen--;
  candidate = fd_pack_peek_bundle_candidate( ctx->pack, 1, &hint, NULL );
  pack_tile_bam_index_remove_work( ctx, 0UL );
  FD_TEST( !pack_tile_bam_candidate_ready( ctx, candidate ) );
  pack_tile_bam_index_insert_work( ctx, 0UL );
  FD_TEST( ctx->bam_candidate_identity_mismatch_cnt>=3UL );
  test_pack_callbacks_step( e );
  FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL );
  test_pack_callbacks_delete( e );
}

static void
test_pack_tile_bam_expired_head_refreshes_crank_readiness( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  test_pack_callbacks_insert( e, 95U, 104UL, 0 );
  /* Construct a stale head without the normal leader-start sweep: a
     slot-105 batch is buffered while no active leader is known. */
  ctx->leader_slot = ULONG_MAX;
  test_pack_callbacks_insert( e, 96U, 105UL, 0 );
  ctx->leader_slot = 104UL;
  /* Isolate the final dispatch guard's eviction path, without the normal
     leader callback's earlier bulk eviction hiding the stale-head case. */
  ctx->leader_slot = ctx->leader_bank_idx = 105UL;
  ctx->crank->enabled = 1;
  e->h->fee_cfg->builder_pubkey[0] = 1U;
  e->h->fee_cfg->version = 1U;
  ctx->crank->gen->configured_epoch = ctx->crank->epoch;
  ulong cancels = test_bundle_cancel_call_cnt;
  test_pack_callbacks_step( e );
  FD_TEST( test_bundle_cancel_call_cnt==cancels+1UL ); /* new head's crank preparation */
  FD_TEST( ctx->crank->metrics[2]==1UL ); /* invalid config, before signing */
  /* The failed crank leaves the builder's tip configuration unapplied. */
  FD_TEST( test_pack_tile_result_cnt( e->h )==1UL );
  test_pack_tile_assert_last_result( e->h, 95U, 104UL, 1U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );
  FD_TEST( ctx->bam_work_cnt==1UL && !test_pack_callbacks_dispatch_count( e ) );
  test_pack_callbacks_delete( e );
}

/* A real tip crank for the callback harness: the cached on-chain tip
   configuration already names builder `applied`, with a 5% commission. */
static void
test_pack_callbacks_crank( test_pack_callbacks_t * e,
                           uchar                   applied ) {
  fd_pack_ctx_t * ctx = e->h->ctx;
  fd_acct_addr_t prog[4];
  for( ulong i=0UL; i<4UL; i++ ) fd_memset( prog+i, (int)( 0x30UL+i ), sizeof(fd_acct_addr_t) );
  FD_TEST( fd_bundle_crank_gen_init( ctx->crank->gen, prog+0, prog+1, prog+2, prog+3, "NONE", 0UL ) );
  ctx->crank->enabled = 1;
  ctx->crank->epoch   = 1UL;
  fd_memset( ctx->crank->identity_pubkey, 0x55, sizeof(fd_acct_addr_t) );
  ctx->crank->prev_config->discriminator = 0x82ccfa1ee0aa0c9bUL;
  fd_acct_addr_t builder[1];
  fd_memset( builder, applied, sizeof(builder) );
  fd_bundle_crank_apply( ctx->crank->gen, ctx->crank->prev_config, builder, ctx->crank->tip_receiver_owner,
                         ctx->crank->epoch, 5UL );
  test_crank_sign_cnt = 0UL;
}

/* The BAM node's current builder, as published by the BAM tile. */
static void
test_pack_callbacks_builder( test_pack_callbacks_t * e,
                             uchar const *           builder,
                             uint                    version ) {
  fd_memcpy( e->h->fee_cfg->builder_pubkey, builder, 32UL );
  e->h->fee_cfg->builder_commission = 5U;
  e->h->fee_cfg->version            = version;
}

static void
test_pack_callbacks_builder_fill( test_pack_callbacks_t * e,
                                  uchar                   fill,
                                  uint                    version ) {
  uchar builder[ 32 ];
  fd_memset( builder, fill, sizeof(builder) );
  test_pack_callbacks_builder( e, builder, version );
}

/* Execle reports the initializer's outcome, then the worker goes idle. */
static void
test_pack_callbacks_ib_landed( test_pack_callbacks_t * e,
                               int                     ib_result ) {
  fd_pack_ctx_t * ctx = e->h->ctx;
  fd_memset( ctx->rebate->rebate, 0, sizeof(fd_pack_rebate_t) );
  ctx->rebate->rebate->ib_result = ib_result;
  ctx->in_kind[0] = IN_KIND_EXECLE;
  after_frag( ctx, 0UL, 0UL, ctx->leader_bank_seq, 0UL, 0UL, 0UL, &e->h->out->stem );
  e->busy[0] = ctx->execle_expect[0];
  test_pack_callbacks_step( e );
}

/* Count dispatched BAM batches and initializers in the executor rings. */
static void
test_pack_callbacks_count( test_pack_callbacks_t const * e,
                           ulong *                       bam_cnt,
                           ulong *                       ib_cnt ) {
  *bam_cnt = *ib_cnt = 0UL;
  for( ulong worker=0UL; worker<2UL; worker++ ) {
    ulong idx = worker ? 3UL : 0UL;
    for( ulong seq=0UL; seq<e->h->out->seqs[idx]; seq++ ) {
      fd_frag_meta_t const * m = &e->h->out->mcaches[idx][fd_mcache_line_idx( seq, TEST_PACK_TILE_MCACHE_DEPTH )];
      fd_txn_e_t const * txns = fd_chunk_to_laddr_const( e->h->ctx->execle_out[worker].mem, m->chunk );
      if( txns->txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE ) (*ib_cnt)++;
      else if( txns->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM ) (*bam_cnt)++;
    }
  }
}

static void
test_pack_callbacks_steps( test_pack_callbacks_t * e,
                           ulong                   cnt ) {
  for( ulong i=0UL; i<cnt; i++ ) test_pack_callbacks_step( e );
}

/* As in jito-solana (bam_scheduler.rs send_to_workers), BAM work dispatches
   only while the current builder's tip configuration is known applied in
   this slot.  After the builder rotates away from a certified [Ready]
   configuration, the next batch must wait when the new initializer
   (0) cannot be created, (1) is rejected by Pack, or (2) is deferred as
   DOES_NOT_FIT; the initializer itself always stays schedulable, and a
   failing crank is retried every 1 ms without signing in between. */
static void
test_pack_tile_bam_crank_binds_dispatch_to_builder( void ) {
  for( int hole=0; hole<3; hole++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    test_pack_callbacks_crank( e, 0x41 );
    test_pack_callbacks_builder_fill( e, 0x41, 2U );
    test_pack_callbacks_leader( e, 104UL );
    test_pack_callbacks_insert( e, 41U, 104UL, 0 );
    test_pack_callbacks_step( e );
    ulong bam_cnt, ib_cnt;
    test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
    FD_TEST( bam_cnt==1UL && !ib_cnt && ctx->crank->metrics[0]==1UL && ctx->bam_tip_cfg_version==2U );
    /* A certified version needs no further crank (no per-callback generate). */
    test_pack_callbacks_insert( e, 42U, 104UL, 0 );
    ulong cancels = test_bundle_cancel_call_cnt;
    test_pack_callbacks_steps( e, 4UL );
    test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
    FD_TEST( bam_cnt==2UL && ctx->crank->metrics[0]==1UL && test_bundle_cancel_call_cnt==cancels );
    for( ulong w=0UL; w<2UL; w++ ) e->busy[w] = ctx->execle_expect[w];
    test_pack_callbacks_steps( e, 2UL );
    FD_TEST( ctx->execle_idle_bitset==3UL );

    /* The builder rotates mid-slot. */
    uchar const clock[ 32 ] = { SYSVAR_CLOCK_ID };
    if( hole==0 ) test_pack_callbacks_builder_fill( e, 0x55, 4U ); /* identity: "already in map" */
    if( hole==1 ) test_pack_callbacks_builder( e, clock, 4U );       /* writes a sysvar */
    if( hole==2 ) {
      test_pack_callbacks_builder_fill( e, 0x42, 4U );
      /* Room for one more 223-byte batch but not the 780-byte initializer. */
      fd_pack_limits_t limits[1];
      fd_pack_get_block_limits( ctx->pack, NULL, limits );
      limits->max_data_bytes_per_block = 3UL*(223UL+48UL);
      fd_pack_set_block_limits( ctx->pack, limits );
    }
    test_pack_callbacks_insert( e, 43U, 104UL, 0 );
    long before = fd_tickcount();
    test_pack_callbacks_step( e );
    /* Model staying inside the retry interval for many callbacks, however
       long the first attempt took (e.g. logging its warning to a file). */
    long next = ctx->bam_crank_next_ticks;
    ctx->bam_crank_next_ticks = LONG_MAX;
    test_pack_callbacks_step( e );
    FD_TEST( ctx->bam_fee_cfg_version==4U && ctx->bam_tip_cfg_version==2U );
    FD_TEST( ctx->crank->metrics[ hole==0 ? 2 : hole==1 ? 3 : 1 ]==1UL );
    FD_TEST( test_crank_sign_cnt==(ulong)( hole>0 ) );
    if( hole==2 ) FD_TEST( fd_pack_contains_initializer_bundle( ctx->pack, (fd_ed25519_sig_t const *)ctx->crank->last_sig, 1 ) );
    else          FD_TEST( next-before>=(long)(0.99e6*ctx->clock->epoch->w) );
    test_pack_callbacks_steps( e, 64UL );
    test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
    FD_TEST( bam_cnt==2UL && !ib_cnt && ctx->bam_work_cnt==1UL );
    FD_TEST( ctx->crank->metrics[2]+ctx->crank->metrics[3]+ctx->crank->metrics[1]==1UL );
    FD_TEST( test_crank_sign_cnt==(ulong)( hole>0 ) );
    ctx->bam_crank_next_ticks = next;

    if( hole<2 ) {
      /* Past the interval a persistent failure retries once more; then the
         node switches to a builder whose initializer lands. */
      ctx->bam_crank_next_ticks = 0L;
      test_pack_callbacks_step( e );
      FD_TEST( ctx->crank->metrics[ hole==0 ? 2 : 3 ]==2UL && test_crank_sign_cnt==(ulong)( 2*hole ) );
      test_pack_callbacks_builder_fill( e, 0x43, 6U );
      ctx->bam_crank_next_ticks = 0L;
      test_pack_callbacks_step( e );
      test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
      FD_TEST( bam_cnt==2UL && ib_cnt==1UL && ctx->crank->metrics[1]==1UL );
      FD_TEST( ctx->bam_tip_cfg_version==6U ); /* Pack holds bundles until it lands */
      if( hole==0 ) {
        /* Another rotation while the initializer is in flight: it certifies
           only its own version, so the batch waits for a second crank. */
        test_pack_callbacks_builder_fill( e, 0x44, 8U );
        test_pack_callbacks_ib_landed( e, 1 );
        test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
        FD_TEST( bam_cnt==2UL && ib_cnt==2UL && ctx->crank->metrics[1]==2UL && ctx->bam_tip_cfg_version==8U );
      }
      test_pack_callbacks_ib_landed( e, 1 );
      test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
      FD_TEST( bam_cnt==3UL && !ctx->bam_work_cnt );
    } else {
      /* The deferred initializer leaves with the slot; the next slot cranks
         again from the restored configuration and BAM work follows it. */
      test_pack_tile_finish_leader_slot( e, "deferred" );
      FD_TEST( !ctx->bam_tip_cfg_version && !fd_pack_avail_txn_cnt( ctx->pack ) );
      for( ulong w=0UL; w<2UL; w++ ) e->busy[w] = ctx->execle_expect[w];
      test_pack_callbacks_steps( e, 2UL );
      FD_TEST( !ctx->drain_execle );
      test_pack_callbacks_leader( e, 105UL );
      test_pack_callbacks_insert( e, 44U, 105UL, 0 );
      ctx->bam_crank_next_ticks = 0L;
      test_pack_callbacks_step( e );
      test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
      FD_TEST( bam_cnt==2UL && ib_cnt==1UL && ctx->crank->metrics[1]==2UL && ctx->bam_tip_cfg_version==4U );
      test_pack_callbacks_ib_landed( e, 1 );
      test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
      FD_TEST( bam_cnt==3UL && !ctx->bam_work_cnt );
    }
    test_pack_callbacks_delete( e );
  }
}

/* BAM activating mid-slot inherits [Ready] from a normal-mode crank for the
   Block Engine builder.  That does not certify the BAM builder: BAM work
   waits for a BAM crank (failing here) instead of running under the Block
   Engine's tip configuration. */
static void
test_pack_tile_bam_activation_requires_bam_crank( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  e->status = 0UL;
  ctx->bam_override_snapshot = 0;
  test_pack_callbacks_crank( e, 0x61 );
  test_pack_callbacks_builder_fill( e, 0x55, 2U ); /* BAM builder: identity, never cranks */
  test_pack_callbacks_leader( e, 104UL );
  fd_txn_p_t invalid[1], valid[1];
  test_pack_tile_make_d18_poc_txns( invalid, valid );
  uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, valid->payload, valid->payload_sz,
                                                 FD_TXN_M_TPU_SOURCE_BUNDLE, 100UL );
  fd_txn_m_t * txnm = (fd_txn_m_t *)resolved;
  txnm->block_engine.bundle_id      = 61UL;
  txnm->block_engine.bundle_txn_cnt = 1UL;
  txnm->block_engine.commission     = 5U;
  fd_memset( txnm->block_engine.commission_pubkey, 0x61, 32UL );
  during_frag( ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
  after_frag( ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &e->h->out->stem );
  ctx->leader_slot = 104UL;
  test_pack_callbacks_step( e );
  FD_TEST( ctx->crank->metrics[0]==1UL && !ctx->crank->metrics[2] ); /* normal-mode crank: [Ready] */
  FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL );
  e->busy[0] = ctx->execle_expect[0];
  test_pack_callbacks_step( e );

  e->status = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
  test_pack_callbacks_insert( e, 51U, 104UL, 0 );
  test_pack_callbacks_step( e );
  FD_TEST( ctx->bam_override_snapshot && ctx->crank->metrics[2]==1UL );
  ctx->bam_crank_next_ticks = LONG_MAX;
  test_pack_callbacks_steps( e, 16UL );
  ulong bam_cnt, ib_cnt;
  test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
  FD_TEST( !bam_cnt && !ib_cnt && ctx->bam_work_cnt==1UL );

  /* A usable BAM builder cranks; its initializer lands, then the batch runs. */
  test_pack_callbacks_builder_fill( e, 0x62, 4U );
  ctx->bam_crank_next_ticks = 0L;
  test_pack_callbacks_step( e );
  test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
  FD_TEST( !bam_cnt && ib_cnt==1UL );
  test_pack_callbacks_ib_landed( e, 1 );
  test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
  FD_TEST( bam_cnt==1UL && !ctx->bam_work_cnt );
  test_pack_callbacks_delete( e );
}

/* [Ready] lasts one slot.  The certification ends with it, so the next
   slot cranks again (no crank-skip deadlock in [NotInitialized]). */
static void
test_pack_tile_bam_crank_recertifies_each_slot( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_crank( e, 0x41 );
  test_pack_callbacks_builder_fill( e, 0x41, 2U );
  for( ulong slot=104UL; slot<107UL; slot++ ) {
    test_pack_callbacks_leader( e, slot );
    test_pack_callbacks_insert( e, (uint)slot, slot, 0 );
    test_pack_callbacks_step( e );
    FD_TEST( ctx->crank->metrics[0]==slot-103UL && test_pack_callbacks_dispatch_count( e )==slot-103UL );
    FD_TEST( ctx->bam_tip_cfg_version==2U && !ctx->bam_work_cnt );
    test_pack_tile_finish_leader_slot( e, "recertify" );
    FD_TEST( !ctx->bam_tip_cfg_version );
    for( ulong w=0UL; w<2UL; w++ ) e->busy[w] = ctx->execle_expect[w];
    test_pack_callbacks_steps( e, 2UL );
  }
  test_pack_callbacks_delete( e );
}

/* An ownership handoff deleting a queued initializer restores its crank
   state: the retry creates the tip distribution account only if missing. */
static void
test_pack_tile_bam_deleted_initializer_restores_crank_state( void ) {
  for( int exists=0; exists<2; exists++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    test_pack_callbacks_crank( e, 0x41 );
    if( !exists ) fd_memset( ctx->crank->tip_receiver_owner, 0, sizeof(fd_acct_addr_t) );
    test_pack_callbacks_builder_fill( e, 0x42, 2U );
    test_pack_callbacks_leader( e, 104UL );
    test_pack_callbacks_insert( e, 41U, 104UL, 0 );
    ctx->execle_idle_bitset = 0UL; /* the initializer stays queued */
    test_pack_callbacks_step( e );
    e->generation = (8UL<<1) | 1UL;
    pack_tile_sync_bam_ownership_generation( ctx );
    ctx->execle_idle_bitset = 3UL;
    test_pack_callbacks_insert( e, 42U, 104UL, 0 );
    test_pack_callbacks_step( e );
    fd_microblock_execle_trailer_t const * trailer;
    FD_TEST( ctx->crank->metrics[1]==2UL && test_pack_callbacks_output( e, 0UL, &trailer )->txnp->payload_sz==
             ( exists ? sizeof(fd_bundle_crank_2_t) : sizeof(fd_bundle_crank_3_t) ) );
    test_pack_callbacks_delete( e );
  }
}

/* As in jito-solana, slot end retires all BAM work: a batch for a later
   slot that is still assembling when this one ends reports OUTSIDE. */
static void
test_pack_tile_bam_partial_close_reports_outside_slot( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  test_pack_tile_send_bam_resolv_frag( e->h, 101U, 9U, 7U, 105UL, 0U, 2U, 1, 104UL, 101U );
  FD_TEST( ctx->current_bundle->txn_received==1UL && !test_pack_tile_result_cnt( e->h ) );
  test_pack_tile_finish_leader_slot( e, "partial-close" );
  FD_TEST( ctx->bam_min_admission_slot==105UL && !test_pack_tile_result_cnt( e->h ) );
  test_pack_tile_send_bam_resolv_frag( e->h, 101U, 9U, 7U, 105UL, 1U, 2U, 1, 100UL, 102U );
  FD_TEST( test_pack_tile_result_cnt( e->h )==1UL && !ctx->bam_work_cnt );
  test_pack_tile_assert_last_result( e->h, 101U, 105UL, 2U, FD_BAM_SCHED_ERR_OUTSIDE_SLOT, 0U );
  test_pack_callbacks_delete( e );
}


/* Without BAM, a leader slot ends exactly as upstream: the BAM hook neither
   counts first-event outcomes nor advances the BAM admission floor. */
static void
test_pack_tile_bam_end_slot_hook_off_without_bam( void ) {
  for( int reason=0; reason<2; reason++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    ctx->bam_status_fseq = NULL;
    ctx->bam_override_snapshot = 0;
    test_pack_callbacks_leader( e, 104UL );
    if( reason ) {
      ctx->slot_end_ns = 0L; /* after_credit's time-based end of slot */
      test_pack_callbacks_step( e );
    } else {
      test_pack_tile_finish_leader_slot( e, "no-bam" );
    }
    FD_TEST( ctx->leader_slot==ULONG_MAX && ctx->drain_execle );
    for( ulong i=0UL; i<FD_METRICS_ENUM_PACK_BAM_FIRST_EVENT_RESULT_CNT; i++ )
      FD_TEST( !ctx->bam_first_insert_result_cnt[ i ] && !ctx->bam_first_schedule_result_cnt[ i ] );
    FD_TEST( !ctx->bam_min_admission_slot );
    test_pack_callbacks_delete( e );
  }
}

/* A replay message (fast leader handover) through the pack callbacks. */
static void
test_pack_callbacks_replay( test_pack_callbacks_t * e,
                            ulong                   sig,
                            void const *            msg,
                            ulong                   sz ) {
  fd_pack_ctx_t * ctx = e->h->ctx;
  uchar buf[ sizeof(fd_became_leader_t) ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  FD_TEST( sz<=sizeof(buf) );
  fd_memcpy( buf, msg, sz );
  ctx->in_kind[0] = IN_KIND_REPLAY;
  ctx->in[0] = (fd_pack_in_ctx_t){ .mem=fd_type_pun( buf ), .chunk0=0UL, .wmark=0UL };
  during_frag( ctx, 0UL, 0UL, sig, 0UL, sz, 0UL );
  after_frag( ctx, 0UL, 0UL, sig, sz, 0UL, 0UL, &e->h->out->stem );
}

/* BAM ends a leader slot once, when pack ends it: */
static ulong
test_pack_tile_bam_slot_end_cnt( fd_pack_ctx_t const * ctx ) {
  ulong cnt = 0UL;
  for( ulong i=0UL; i<FD_METRICS_ENUM_PACK_BAM_FIRST_EVENT_RESULT_CNT; i++ ) cnt += ctx->bam_first_insert_result_cnt[ i ];
  return cnt;
}

/* Fast leader handover: a slot on an unconfirmed parent ends when
   replay resolves the parent, not at its deadline, and a parent switch
   does not end it.  BAM ends the slot exactly once, with pack's
   end_slot, so pending BAM work waits out the held end unscheduled and
   is retired then. */
static void
test_pack_tile_bam_end_slot_fast_leader_handover( void ) {
  for( int path=0; path<5; path++ ) { /* confirm, abandon held, abandon open, switch parent, abandon mid-switch */
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
    test_pack_callbacks_leader_on( e, 104UL, 1 );
    FD_TEST( ctx->slot_parent_unconfirmed );
    ulong ends0       = test_pack_tile_bam_slot_end_cnt( ctx );
    ulong unscheduled = FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED );
    ulong done0       = e->h->out->seqs[1];

    if( path<2 ) {
      ctx->slot_end_ns = 0L;
      test_pack_callbacks_step( e );
      FD_TEST( ctx->slot_end_held && ctx->leader_slot==104UL && e->h->out->seqs[1]==done0 );
      FD_TEST( test_pack_tile_bam_slot_end_cnt( ctx )==ends0 && ctx->bam_min_admission_slot<105UL );
      test_pack_callbacks_insert( e, 81U, 104UL, 0 );
      test_pack_callbacks_step( e );
      FD_TEST( ctx->bam_work_cnt==1UL && !test_pack_callbacks_dispatch_count( e ) );
    }

    if( path>=3 ) {
      fd_replay_update_parent_t update = { .slot=104UL, .parent_slot=102UL, .slot_end_ns=fd_log_wallclock()+(long)3600e9 };
      test_pack_callbacks_replay( e, REPLAY_SIG_UPDATE_PARENT, &update, sizeof(update) );
      FD_TEST( ctx->parent_switch==FD_PACK_PARENT_SWITCH_DRAINING );
      test_pack_callbacks_insert( e, 82U, 104UL, 0 ); /* waits out the switch */
      if( path==4 ) {
        fd_replay_abandon_leader_t abandon = { .slot=104UL };
        test_pack_callbacks_replay( e, REPLAY_SIG_ABANDON_LEADER, &abandon, sizeof(abandon) );
        FD_TEST( ctx->switch_abandoned && ctx->leader_slot==104UL && test_pack_tile_bam_slot_end_cnt( ctx )==ends0 );
      }
      test_pack_callbacks_step( e ); /* the execles are idle: PACK_UPDATE_PARENT */
      FD_TEST( ctx->parent_switch==FD_PACK_PARENT_SWITCH_DRAINED && e->h->out->seqs[1]==done0+1UL );
      FD_TEST( ctx->bam_work_cnt==1UL && !test_pack_callbacks_dispatch_count( e ) );
      if( path==4 ) {
        test_pack_callbacks_step( e ); /* ends the slot only now that the prefix drained */
      } else {
        test_pack_callbacks_step( e ); /* no new bank yet: keeps waiting */
        FD_TEST( ctx->parent_switch==FD_PACK_PARENT_SWITCH_DRAINED && e->h->out->seqs[1]==done0+1UL );
        fd_became_leader_t bank = *ctx->_became_leader;
        bank.bank_seq           = 2104UL;
        bank.parent_unconfirmed = 0;
        bank.slot_end_ns        = fd_log_wallclock()+(long)3600e9;
        test_pack_callbacks_replay( e, REPLAY_SIG_UPDATE_PARENT_BANK, &bank, sizeof(bank) );
        test_pack_callbacks_step( e ); /* resumes on the new bank */
        FD_TEST( ctx->parent_switch==FD_PACK_PARENT_SWITCH_NONE && ctx->leader_slot==104UL && ctx->leader_bank_seq==2104UL );
        FD_TEST( e->h->out->seqs[1]==done0+2UL && test_pack_tile_bam_slot_end_cnt( ctx )==ends0 );
        /* The new bank needs its own initializer; model the crank's. */
        fd_pack_set_initializer_bundles_ready( ctx->pack );
        test_pack_callbacks_step( e ); /* the BAM work is scheduled on the new bank */
        FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL && !ctx->bam_work_cnt );
        ulong idx = e->h->out->seqs[0] ? 0UL : 3UL;
        fd_frag_meta_t const * m = &e->h->out->mcaches[idx][fd_mcache_line_idx( e->h->out->seqs[idx]-1UL, TEST_PACK_TILE_MCACHE_DEPTH )];
        uchar const * frag = fd_chunk_to_laddr_const( ctx->execle_out[idx ? 1UL : 0UL].mem, m->chunk );
        fd_microblock_execle_trailer_t const * trailer = (fd_microblock_execle_trailer_t const *)(frag+m->sz-sizeof(fd_microblock_execle_trailer_t));
        FD_TEST( trailer->bank_seq==2104UL );
        ctx->in_kind[0] = IN_KIND_EXECLE; /* rebates of the old bank are dropped, the new bank's taken */
        FD_TEST( before_frag( ctx, 0UL, 0UL, 1104UL ) && !before_frag( ctx, 0UL, 0UL, 2104UL ) );
        ctx->slot_end_ns = 0L;
        test_pack_callbacks_step( e );
      }
    } else if( path==0 ) {
      fd_replay_confirm_parent_t confirm = { .slot=104UL };
      test_pack_callbacks_replay( e, REPLAY_SIG_CONFIRM_PARENT, &confirm, sizeof(confirm) );
    } else {
      fd_replay_abandon_leader_t abandon = { .slot=104UL };
      test_pack_callbacks_replay( e, REPLAY_SIG_ABANDON_LEADER, &abandon, sizeof(abandon) );
    }

    FD_TEST( ctx->leader_slot==ULONG_MAX && !ctx->slot_end_held );
    FD_TEST( test_pack_tile_bam_slot_end_cnt( ctx )==ends0+1UL && ctx->bam_min_admission_slot==105UL );
    FD_TEST( !ctx->bam_work_cnt );
    FD_TEST( FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED )==unscheduled+(ulong)(path<2 || path==4) );
    test_pack_callbacks_delete( e );
  }
}

static void
test_pack_tile_bam_unscheduled_metric( void ) {
  test_pack_callbacks_t e[1];
  test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  test_pack_callbacks_insert( e, 41U, 104UL, 0 );
  test_pack_callbacks_step( e );
  FD_TEST( !e->h->ctx->bam_work_cnt && test_pack_callbacks_dispatch_count( e )==1UL );
  test_pack_callbacks_insert( e, 42U, 104UL, 0 );
  ulong before         = FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED );
  ulong expired_before = FD_MCNT_GET( PACK, TXN_DROPPED_EXPIRED );
  ulong evicted_before = FD_MCNT_GET( PACK, TXN_EVICTED );
  test_pack_tile_finish_leader_slot( e, "metric-test" );
  FD_TEST( FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED )==before+1UL );
  /* Retired at slot end, so counted as expired, not evicted for room */
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_EXPIRED )==expired_before+1UL );
  FD_TEST( FD_MCNT_GET( PACK, TXN_EVICTED )==evicted_before );
  test_pack_callbacks_insert( e, 43U, 105UL, 0 );
  FD_TEST( e->h->ctx->bam_work_cnt==1UL );
  test_pack_tile_finish_leader_slot( e, "metric-test" );
  FD_TEST( FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED )==before+1UL );

  /* As in jito-solana, any slot change, even a backward leader
     notification, retires all pending work, future targets included. */
  test_pack_callbacks_leader( e, 103UL );
  test_pack_tile_finish_leader_slot( e, "metric-backward" );
  FD_TEST( FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED )==before+2UL );
  FD_TEST( !e->h->ctx->bam_work_cnt );
  test_pack_callbacks_leader( e, 106UL );
  test_pack_callbacks_insert( e, 44U, 106UL, 0 );
  e->h->ctx->slot_end_ns = 0L; /* after_credit's time-based end of slot */
  test_pack_callbacks_step( e );
  FD_TEST( FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED )==before+3UL );
  test_pack_callbacks_insert( e, 45U, 109UL, 0 );
  FD_TEST( e->h->ctx->bam_work_cnt==1UL );

  /* Ownership retirement removes pending work before a later slot closes. */
  test_pack_callbacks_leader( e, 109UL );
  e->generation = (8UL<<1) | 1UL;
  pack_tile_sync_bam_ownership_generation( e->h->ctx );
  FD_TEST( !e->h->ctx->bam_work_cnt );
  test_pack_tile_finish_leader_slot( e, "metric-ownership" );
  FD_TEST( FD_MCNT_GET( PACK, BAM_WORK_SLOT_END_UNSCHEDULED )==before+3UL );
  test_pack_callbacks_delete( e );
}

static uchar test_pack_tile_verify_scratch[ 1UL<<20 ] __attribute__((aligned(128)));

static void
test_pack_callbacks_insert_block_engine_bundle( test_pack_callbacks_t * e,
                                                ulong                   bundle_id,
                                                ulong                   txn_cnt,
                                                uchar                   sig_seed ) {
  fd_txn_p_t invalid_txn[1], valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );
  for( ulong i=0UL; i<txn_cnt; i++ ) {
    uchar resolved_buf[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
    ulong leader_slot = e->h->ctx->leader_slot;
    ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved_buf, valid_txn->payload,
                                                   valid_txn->payload_sz, FD_TXN_M_TPU_SOURCE_BUNDLE, 100UL );
    e->h->ctx->leader_slot = leader_slot;
    fd_txn_m_t * txnm = (fd_txn_m_t *)resolved_buf;
    txnm->block_engine.bundle_id      = bundle_id;
    txnm->block_engine.bundle_txn_cnt = txn_cnt;
    test_pack_tile_fill_sig( fd_txn_m_payload( txnm )+1UL, (uchar)( sig_seed+i ) );
    during_frag( e->h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
    after_frag( e->h->ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &e->h->out->stem );
  }
}

/* As in jito-solana, BAM activation clears pending Block Engine bundles.
   BAM bundles, initializers (governed by remove_ib) and TPU transactions
   remain, and the cleared bundles stop counting toward Pack's
   half-depth bundle cap. */
static void
test_pack_tile_bam_activation_purges_block_engine_bundles( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  e->status = 0UL;
  ctx->bam_override_snapshot = 0;

  /* Interleave deleted and retained bundles: BE, BAM, BE(2), then an
     initializer and a TPU transaction outside the bundle cap. */
  test_pack_callbacks_insert_block_engine_bundle( e, 77UL, 1UL, 70U );
  test_pack_callbacks_insert( e, 40U, 104UL, 1 );
  test_pack_callbacks_insert_block_engine_bundle( e, 78UL, 2UL, 72U );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==4UL && ctx->bam_work_cnt==1UL );
  fd_txn_p_t invalid_txn[1], valid_txn[1];
  test_pack_tile_make_d18_poc_txns( invalid_txn, valid_txn );
  ulong deleted;
  fd_txn_e_t * _ib[1];
  fd_txn_e_t * const * ib = fd_pack_insert_bundle_init( ctx->pack, _ib, 1UL );
  *ib[0]->txnp = *valid_txn;
  test_pack_tile_fill_sig( ib[0]->txnp->payload+1UL, 90U );
  FD_TEST( fd_pack_insert_bundle_fini( ctx->pack, ib, 1UL, 1000UL, FD_PACK_IB_TYPE_NORMAL, NULL, &deleted )>=0 );
  fd_txn_e_t * tpu = fd_pack_insert_txn_init( ctx->pack );
  *tpu->txnp = *valid_txn;
  test_pack_tile_fill_sig( tpu->txnp->payload+1UL, 91U );
  tpu->txnp->payload[ TXN(tpu->txnp)->acct_addr_off ] ^= 91U;
  FD_TEST( fd_pack_insert_txn_fini( ctx->pack, tpu, 1000UL, &deleted )>=0 );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==6UL );

  /* Until Pack observes the activation, the cap rejects more BAM work. */
  e->status = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
  ulong * prio_rejects = &ctx->insert_result[ FD_PACK_INSERT_REJECT_PRIORITY + FD_PACK_INSERT_RETVAL_OFF ];
  ulong prio_before = *prio_rejects;
  test_pack_callbacks_insert( e, 41U, 104UL, 1 );
  FD_TEST( *prio_rejects==prio_before+1UL && ctx->bam_work_cnt==1UL );

  /* The first callback after the edge purges, even when not leader. */
  ulong deleted_before = FD_MCNT_GET( PACK, TXN_EVICTED );
  test_pack_callbacks_step( e );
  FD_TEST( ctx->leader_slot==ULONG_MAX && ctx->bam_override_snapshot );
  FD_TEST( FD_MCNT_GET( PACK, TXN_EVICTED )==deleted_before+3UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==3UL );
  FD_TEST( !fd_pack_verify( ctx->pack, test_pack_tile_verify_scratch ) );
  fd_ed25519_sig_t sig;
  test_pack_tile_fill_sig( sig, 40U );
  FD_TEST( fd_pack_contains_bam_bundle( ctx->pack, (fd_ed25519_sig_t const *)&sig, 40U, 9U, 1 ) );
  test_pack_tile_fill_sig( sig, 90U );
  FD_TEST( fd_pack_contains_initializer_bundle( ctx->pack, (fd_ed25519_sig_t const *)&sig, 0 ) );

  test_pack_callbacks_insert( e, 42U, 104UL, 1 );
  FD_TEST( *prio_rejects==prio_before+1UL && ctx->bam_work_cnt==2UL );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==4UL );

  /* Later callbacks delete nothing more, and the deactivation edge
     retires only the pending BAM work. */
  test_pack_callbacks_step( e );
  FD_TEST( FD_MCNT_GET( PACK, TXN_EVICTED )==deleted_before+3UL );
  e->status = 0UL;
  test_pack_callbacks_step( e );
  FD_TEST( FD_MCNT_GET( PACK, TXN_EVICTED )==deleted_before+5UL && !ctx->bam_override_snapshot );
  FD_TEST( !ctx->bam_work_cnt && fd_pack_avail_txn_cnt( ctx->pack )==2UL );
  FD_TEST( !fd_pack_verify( ctx->pack, test_pack_tile_verify_scratch ) );
  test_pack_callbacks_delete( e );
}

/* A deactivation bumps the generation and holds the override until Pack
   acknowledges.  Work drained in that window carries the new generation,
   so Pack admits it, and once the override is released it cannot
   dispatch until BAM reactivates.  Pack retires it before scheduling, as
   it does a frag that lands after the release, so it cannot hold a Block
   Engine bundle until slot end. */
static void
test_pack_tile_bam_deactivation_retires_pending_work( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );

  e->generation = (8UL<<1) | 1UL;
  test_pack_callbacks_step( e );
  FD_TEST( ctx->bam_ownership_gen==8U && e->generation==(8UL<<1) );
  test_pack_callbacks_insert( e, 60U, 104UL, 0 );
  FD_TEST( ctx->bam_work_cnt==1UL );

  ulong evicted = FD_MCNT_GET( PACK, TXN_EVICTED );
  e->status = 0UL;
  test_pack_callbacks_step( e );
  FD_TEST( !ctx->bam_override_snapshot && !ctx->bam_work_cnt );
  FD_TEST( FD_MCNT_GET( PACK, TXN_EVICTED )==evicted+1UL );

  test_pack_callbacks_insert( e, 61U, 104UL, 0 );
  test_pack_callbacks_insert_block_engine_bundle( e, 88UL, 1UL, 80U );
  test_pack_callbacks_steps( e, 16UL );
  FD_TEST( !ctx->bam_work_cnt && FD_MCNT_GET( PACK, TXN_EVICTED )==evicted+2UL );
  FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL );
  FD_TEST( !fd_pack_verify( ctx->pack, test_pack_tile_verify_scratch ) );
  test_pack_callbacks_delete( e );
}

/* Pack refreshes its snapshot before retiring, so work the bam tile
   drained right after activating, which reached Pack before Pack saw
   the activation, is kept and dispatches. */
static void
test_pack_tile_bam_activation_keeps_early_work( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  e->status = 0UL;
  test_pack_callbacks_step( e );
  e->status = FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
  test_pack_callbacks_insert( e, 62U, 104UL, 0 );
  FD_TEST( !ctx->bam_override_snapshot && ctx->bam_work_cnt==1UL );
  test_pack_callbacks_step( e );
  FD_TEST( ctx->bam_override_snapshot && test_pack_callbacks_dispatch_count( e )==1UL );
  test_pack_callbacks_delete( e );
}

/* Retiring BAM work at the head exposes the deferred Block Engine bundle
   behind it, whose metadata drives the normal crank.  The crank fails
   before signing and leaves that bundle in pack. */
static void
test_pack_tile_bam_retired_work_unblocks_normal_crank( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  e->status = 0UL;
  ctx->bam_override_snapshot = 0;
  test_pack_callbacks_leader( e, 104UL );
  test_pack_callbacks_insert_block_engine_bundle( e, 61UL, 1UL, 60U );
  /* Too few bytes this slot for the 223-byte bundle defers it. */
  fd_pack_limits_t limits[1];
  fd_pack_get_block_limits( ctx->pack, NULL, limits );
  ulong old_bytes = limits->max_data_bytes_per_block;
  limits->max_data_bytes_per_block = 48UL+FD_TXN_MIN_SERIALIZED_SZ;
  fd_pack_set_block_limits( ctx->pack, limits );
  fd_txn_e_t output[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  for( ulong j=0UL; j<128UL; j++ )
    FD_TEST( !fd_pack_schedule_next_microblock( ctx->pack, CUS_PER_MICROBLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE, output ) );
  limits->max_data_bytes_per_block = old_bytes;
  fd_pack_set_block_limits( ctx->pack, limits );
  test_pack_callbacks_insert( e, 62U, 104UL, 1 );
  ulong hint;
  fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( ctx->pack, 0, &hint, NULL );
  FD_TEST( candidate && candidate->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  /* Invalid on-chain config: the crank fails before signing. */
  ctx->crank->enabled = 1;
  ctx->crank->gen->configured_epoch = ctx->crank->epoch;
  test_pack_callbacks_step( e );
  FD_TEST( ctx->crank->metrics[2]==1UL );
  FD_TEST( !test_pack_callbacks_dispatch_count( e ) );
  FD_TEST( fd_pack_avail_txn_cnt( ctx->pack )==1UL && !ctx->bam_work_cnt );
  test_pack_callbacks_delete( e );
}

/* As in jito-solana (fetch_stage_manager.rs drops TPU packets while it
   advertises BAM's TPU), a TPU transaction that arrives in BAM mode is
   dropped, so a mid-slot BAM deactivation has no backlog from BAM
   mode to schedule in that slot.  One that arrives after deactivation
   schedules in the same slot. */
static void
test_pack_tile_bam_tpu_dropped_until_deactivation( void ) {
  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_PERF );
  test_txn_use_real_pack = 1;
  test_pack_callbacks_leader( e, 104UL );

  fd_txn_p_t invalid[1], tpu[1];
  test_pack_tile_make_d18_poc_txns( invalid, tpu );
  test_pack_tile_fill_sig( tpu->payload+1UL, 80U );
  tpu->payload[ TXN(tpu)->acct_addr_off ] ^= 80U;
  uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, tpu->payload, tpu->payload_sz,
                                                 FD_TXN_M_TPU_SOURCE_QUIC, 104UL );
  during_frag( ctx, 0UL, 0UL, 104UL, 0UL, sz, 0UL );
  after_frag( ctx, 0UL, 0UL, 104UL, sz, 0UL, 0UL, &e->h->out->stem );
  FD_TEST( !test_insert_txn_init_call_cnt && !test_insert_txn_fini_call_cnt && !test_insert_txn_cancel_call_cnt );
  FD_TEST( !ctx->cur_spot && !fd_pack_avail_txn_cnt( ctx->pack ) );

  /* BAM work dispatches. */
  test_pack_callbacks_insert( e, 40U, 104UL, 1 );
  test_pack_callbacks_steps( e, 4UL );
  ulong bam_cnt, ib_cnt;
  test_pack_callbacks_count( e, &bam_cnt, &ib_cnt );
  FD_TEST( bam_cnt==1UL && test_pack_callbacks_dispatch_count( e )==1UL );

  /* After deactivation nothing is left to schedule in this slot. */
  e->status = 0UL;
  test_pack_callbacks_steps( e, 4UL );
  FD_TEST( !ctx->bam_override_snapshot && ctx->leader_slot==104UL );
  FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL && !fd_pack_avail_txn_cnt( ctx->pack ) );

  /* A TPU transaction arriving after deactivation schedules in this slot. */
  sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, tpu->payload, tpu->payload_sz,
                                           FD_TXN_M_TPU_SOURCE_QUIC, 104UL );
  during_frag( ctx, 0UL, 0UL, 104UL, 0UL, sz, 0UL );
  after_frag( ctx, 0UL, 0UL, 104UL, sz, 0UL, 0UL, &e->h->out->stem );
  FD_TEST( test_insert_txn_fini_call_cnt==1UL && fd_pack_avail_txn_cnt( ctx->pack )==1UL );
  test_pack_callbacks_step( e );
  FD_TEST( test_pack_callbacks_dispatch_count( e )==2UL && !fd_pack_avail_txn_cnt( ctx->pack ) );
  fd_microblock_execle_trailer_t const * trailer;
  fd_txn_e_t const * txn = test_pack_callbacks_output( e, 1UL, &trailer );
  FD_TEST( txn && txn->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_QUIC && !trailer->is_bundle );
  FD_TEST( !memcmp( fd_txn_get_signatures( TXN(txn->txnp), txn->txnp->payload ), tpu->payload+1UL, 64UL ) );
  test_pack_callbacks_delete( e );
}

/* A TPU frag dropped between members of a BAM batch leaves the
   batch's assembly as if it had not arrived: the drop follows the reset
   of is_bundle. */
static void
test_pack_tile_bam_tpu_drop_between_bam_members( void ) {
  ulong obs[ 2 ][ 6 ];
  for( int with_tpu=0; with_tpu<2; with_tpu++ ) {
    test_pack_callbacks_t e[1];
    fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_PERF );
    test_txn_use_real_pack = 1;
    test_pack_callbacks_leader( e, 104UL );

    test_pack_tile_send_bam_resolv_frag( e->h, 101U, 9U, 7U, 104UL, 0U, 2U, 1, 104UL, 101U );
    FD_TEST( ctx->current_bundle->txn_received==1UL && ctx->current_bundle_bam->is_bam );

    if( with_tpu ) {
      fd_txn_p_t invalid[1], tpu[1];
      test_pack_tile_make_d18_poc_txns( invalid, tpu );
      test_pack_tile_fill_sig( tpu->payload+1UL, 80U );
      uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
      ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, tpu->payload, tpu->payload_sz,
                                                     FD_TXN_M_TPU_SOURCE_QUIC, 104UL );
      during_frag( ctx, 0UL, 0UL, 104UL, 0UL, sz, 0UL );
      after_frag( ctx, 0UL, 0UL, 104UL, sz, 0UL, 0UL, &e->h->out->stem );
      FD_TEST( !test_insert_txn_init_call_cnt && !ctx->cur_spot );
      FD_TEST( ctx->current_bundle->txn_received==1UL && ctx->current_bundle_bam->is_bam );
      FD_TEST( !test_pack_tile_result_cnt( e->h ) );
    }

    test_pack_tile_send_bam_resolv_frag( e->h, 101U, 9U, 7U, 104UL, 1U, 2U, 1, 104UL, 102U );
    obs[ with_tpu ][ 0 ] = test_pack_tile_result_cnt( e->h );
    obs[ with_tpu ][ 1 ] = ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_ACCEPTED_IDX ];
    obs[ with_tpu ][ 2 ] = ctx->bam_work_cnt;
    obs[ with_tpu ][ 3 ] = fd_pack_avail_txn_cnt( ctx->pack );
    obs[ with_tpu ][ 4 ] = test_insert_fini_call_cnt;
    obs[ with_tpu ][ 5 ] = ctx->current_bundle->txn_received;
    test_pack_callbacks_delete( e );
  }
  FD_TEST( !memcmp( obs[ 0 ], obs[ 1 ], sizeof(obs[ 0 ]) ) );
}

/* Without a BAM tile, unprivileged_init sizes BAM tracking to zero.  A
   leader slot with TPU and Block Engine ingress then runs as without
   FireBAM: the TPU transaction reaches Pack (stubbed insert), the bundle
   dispatches from the real Pack, and no BAM state is touched. */
static void
test_pack_tile_bam_disabled_zero_capacity( void ) {
  static fd_topo_tile_t tile[1];
  tile->pack.max_pending_transactions = 4096UL;
  tile->pack.bam_enabled              = 0;
  FD_TEST( !pack_tile_bam_work_max( tile ) );
  tile->pack.bam_enabled              = 1;
  FD_TEST( pack_tile_bam_work_max( tile )==fd_ulong_min( 4096UL, PACK_BAM_WORK_MAX ) );

  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  ctx->bam_status_fseq       = NULL;
  ctx->bam_gen_fseq          = NULL;
  ctx->bam_override_snapshot = 0;
  ctx->bam_work_max          = 0UL;
  test_pack_callbacks_leader( e, 104UL );
  test_pack_callbacks_insert_block_engine_bundle( e, 77UL, 2UL, 70U );
  fd_txn_p_t invalid[1], tpu[1];
  test_pack_tile_make_d18_poc_txns( invalid, tpu );
  test_pack_tile_fill_sig( tpu->payload+1UL, 80U );
  uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, tpu->payload, tpu->payload_sz,
                                                 FD_TXN_M_TPU_SOURCE_QUIC, 104UL );
  ulong tpu_inserts = test_insert_txn_fini_call_cnt;
  during_frag( ctx, 0UL, 0UL, 104UL, 0UL, sz, 0UL );
  after_frag( ctx, 0UL, 0UL, 104UL, sz, 0UL, 0UL, &e->h->out->stem );
  FD_TEST( test_insert_txn_fini_call_cnt==tpu_inserts+1UL );
  FD_TEST( ctx->insert_result[ FD_PACK_INSERT_RETVAL_OFF+FD_PACK_INSERT_ACCEPT_NONVOTE_ADD ]==3UL );

  test_pack_callbacks_steps( e, 4UL );
  FD_TEST( test_pack_callbacks_dispatch_count( e )==1UL && !fd_pack_avail_txn_cnt( ctx->pack ) );
  fd_microblock_execle_trailer_t const * trailer;
  fd_txn_e_t const * txn = test_pack_callbacks_output( e, 0UL, &trailer );
  FD_TEST( trailer->is_bundle && txn->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( !ctx->bam_work_cnt && !test_pack_tile_result_cnt( e->h ) );

  test_pack_tile_finish_leader_slot( e, "zero-capacity" );
  FD_TEST( ctx->leader_slot==ULONG_MAX && !ctx->bam_min_admission_slot );
  for( ulong i=0UL; i<FD_METRICS_ENUM_PACK_BAM_FIRST_EVENT_RESULT_CNT; i++ )
    FD_TEST( !ctx->bam_first_insert_result_cnt[ i ] && !ctx->bam_first_schedule_result_cnt[ i ] );
  test_pack_callbacks_delete( e );
}

/* Under BAM, pack has only upstream's inputs: execution feedback comes
   from replay, as without BAM.  A malloc-backed topology, as in
   test_verify_tile_bam, maps them with unprivileged_init (which would
   FD_LOG_ERR on any other input), and an executed signature sent on
   the replay in reaches pack through the mapped in. */

#define TEST_PACK_INIT_ALLOC_MAX (24UL)
static void * test_pack_init_allocs[ TEST_PACK_INIT_ALLOC_MAX ];
static ulong  test_pack_init_alloc_cnt;

static void *
test_pack_init_alloc( ulong align,
                      ulong sz ) {
  FD_TEST( test_pack_init_alloc_cnt<TEST_PACK_INIT_ALLOC_MAX );
  sz = fd_ulong_align_up( sz, align );
  void * p = aligned_alloc( align, sz );
  FD_TEST( p );
  fd_memset( p, 0, sz );
  return test_pack_init_allocs[ test_pack_init_alloc_cnt++ ] = p;
}

static void
test_pack_init_link( fd_topo_t *  topo,
                     char const * name,
                     ulong        mtu ) {
  fd_topo_link_t * link = fd_topob_link( topo, name, "wksp", TEST_PACK_TILE_MCACHE_DEPTH, mtu, 1UL );
  ulong data_sz = fd_dcache_req_data_sz( mtu, TEST_PACK_TILE_MCACHE_DEPTH, 1UL, 1 );
  link->mcache = fd_mcache_join( fd_mcache_new( test_pack_init_alloc( fd_mcache_align(), fd_mcache_footprint( TEST_PACK_TILE_MCACHE_DEPTH, 0UL ) ),
                                                TEST_PACK_TILE_MCACHE_DEPTH, 0UL, 0UL ) );
  link->dcache = fd_dcache_join( fd_dcache_new( test_pack_init_alloc( fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ) ), data_sz, 0UL ) );
  FD_TEST( link->mcache && link->dcache );
  topo->objs[ link->mcache_obj_id ].offset = (ulong)link->mcache;
  topo->objs[ link->dcache_obj_id ].offset = (ulong)link->dcache;
}

static fd_topo_tile_t *
test_pack_init_topo( fd_topo_t ** _topo,
                     int          bam ) {
  fd_topo_t * topo = fd_topob_new( test_pack_init_alloc( alignof(fd_topo_t), sizeof(fd_topo_t) ), "pack-bam-init" );
  fd_topob_wksp( topo, "wksp" )->wksp = NULL; /* objects are malloc'd, offsets are addresses */
  test_pack_init_link( topo, "resolv_pack",  FD_TPU_RESOLVED_MTU );
  test_pack_init_link( topo, "replay_out",   fd_ulong_max( sizeof(fd_became_leader_t), sizeof(fd_replay_txn_executed_t) ) );
  test_pack_init_link( topo, "pack_execle",  FD_PACK_EXECLE_MTU );
  test_pack_init_link( topo, "pack_poh",     sizeof(fd_done_packing_t) );
  if( bam ) {
    test_pack_init_link( topo, "pack_bam_ldr", sizeof(fd_bam_leader_state_t) );
    test_pack_init_link( topo, "pack_bam_res", sizeof(fd_bam_bundle_result_t) );
  }

  fd_topo_tile_t * tile = fd_topob_tile( topo, "pack", "wksp", "wksp", 0UL, 0, 0, 0 );
  tile->pack.max_pending_transactions = 64UL;
  tile->pack.execle_tile_count        = 1UL;
  tile->pack.max_cost_per_block       = FD_PACK_MAX_COST_PER_BLOCK_UPPER_BOUND;
  tile->pack.max_shreds_per_block     = FD_SHRED_BLK_MAX;
  tile->pack.schedule_strategy        = FD_PACK_STRATEGY_BALANCED;
  if( bam ) tile->pack.bam_enabled    = 1;
  fd_topob_tile_in ( topo, "pack", 0UL, "wksp", "resolv_pack",  0UL, FD_TOPOB_RELIABLE, FD_TOPOB_POLLED );
  fd_topob_tile_in ( topo, "pack", 0UL, "wksp", "replay_out",   0UL, FD_TOPOB_RELIABLE, FD_TOPOB_POLLED );
  fd_topob_tile_out( topo, "pack", 0UL, "pack_execle", 0UL );
  fd_topob_tile_out( topo, "pack", 0UL, "pack_poh",    0UL );
  if( bam ) {
    fd_topob_tile_out( topo, "pack", 0UL, "pack_bam_ldr", 0UL );
    fd_topob_tile_out( topo, "pack", 0UL, "pack_bam_res", 0UL );
    char const * prop[ 2 ] = { "bam_status", "bam_gen" };
    for( ulong i=0UL; i<2UL; i++ ) {
      fd_topo_obj_t * obj = fd_topob_obj( topo, "fseq", "wksp" );
      obj->offset = (ulong)fd_fseq_new( test_pack_init_alloc( fd_fseq_align(), fd_fseq_footprint() ), 0UL );
      FD_TEST( fd_pod_insert_ulong( topo->props, prop[ i ], obj->id ) );
    }
  }

  fd_topo_obj_t * busy = fd_topob_obj( topo, "fseq", "wksp" );
  busy->offset = (ulong)fd_fseq_new( test_pack_init_alloc( fd_fseq_align(), fd_fseq_footprint() ), ULONG_MAX );
  FD_TEST( fd_pod_insertf_ulong( topo->props, busy->id, "execle_busy.%lu", 0UL ) );
  topo->objs[ tile->tile_obj_id ].offset = (ulong)test_pack_init_alloc( scratch_align(), scratch_footprint( tile ) );
  *_topo = topo;
  return tile;
}

/* A BAM node has pack keep BAM's guarantees from boot, before any BAM
   bundle arrives. */
static void
test_pack_tile_unprivileged_init_enables_bam( void ) {
  ulong seeds[ 2 ];
  for( ulong i=0UL; i<2UL; i++ ) {
    fd_topo_t * topo;
    fd_topo_tile_t * tile = test_pack_init_topo( &topo, 1 );
    privileged_init( topo, tile );
    unprivileged_init( topo, tile );
    fd_pack_ctx_t * ctx = fd_topo_obj_laddr( topo, tile->tile_obj_id );
    FD_TEST( ctx->bam_work_max && ctx->bam_status_fseq && ctx->bam_gen_fseq );
    FD_TEST( fd_pack_bam_enabled( ctx->pack ) );
    seeds[ i ] = pack_bam_sig_map_seed( ctx->bam_sig_map );
    fd_pack_delete( fd_pack_leave( ctx->pack ) );
    while( test_pack_init_alloc_cnt ) free( test_pack_init_allocs[ --test_pack_init_alloc_cnt ] );
  }
  FD_TEST( seeds[ 0 ]!=seeds[ 1 ] );
}

static void
test_pack_tile_unprivileged_init_maps_replay_feedback( void ) {
  fd_topo_t * topo;
  fd_topo_tile_t * tile = test_pack_init_topo( &topo, 0 );

  privileged_init( topo, tile );
  fd_pack_ctx_t * ctx = fd_topo_obj_laddr( topo, tile->tile_obj_id );
  /* Init resets BAM state itself, without relying on zeroed scratch. */
  ctx->bam_work_cnt                  = 1UL;
  ctx->bam_current_slot_has_bam_work = 1U;
  unprivileged_init( topo, tile );
  ulong in_idx = fd_topo_find_tile_in_link( topo, tile, "replay_out", 0UL );
  FD_TEST( in_idx==1UL );
  FD_TEST( ctx->in_kind[ 0 ]==IN_KIND_RESOLV && ctx->in_kind[ in_idx ]==IN_KIND_REPLAY );
  FD_TEST( !ctx->bam_work_max && !ctx->bam_status_fseq ); /* no BAM objects: BAM tracking stays off */
  FD_TEST( !fd_pack_bam_enabled( ctx->pack ) );
  FD_TEST( !ctx->bam_work_cnt && !ctx->bam_current_slot_has_bam_work );

  /* A committable execution copies the signature out of that in's
     dcache and deletes it from pack (stubbed). */
  int use_real_pack = test_delete_use_real_pack;
  test_delete_use_real_pack = 0;
  uchar txn_sig[ FD_TXN_SIGNATURE_SZ ];
  for( ulong i=0UL; i<FD_TXN_SIGNATURE_SZ; i++ ) txn_sig[ i ] = (uchar)( 0x40UL+i );
  ulong chunk = ctx->in[ in_idx ].chunk0;
  fd_replay_txn_executed_t * executed = fd_chunk_to_laddr( ctx->in[ in_idx ].mem, chunk );
  TXN(executed->txn)->transaction_version = FD_TXN_VLEGACY;
  TXN(executed->txn)->signature_cnt       = 1U;
  TXN(executed->txn)->signature_off       = 1U;
  fd_memcpy( executed->txn->payload+1UL, txn_sig, FD_TXN_SIGNATURE_SZ );
  executed->is_committable = 1;
  ulong delete_cnt   = test_delete_call_cnt;
  ulong executed_cnt = FD_MCNT_GET( PACK, TXN_DROPPED_ALREADY_EXECUTED );
  during_frag( ctx, in_idx, 0UL, REPLAY_SIG_TXN_EXECUTED, chunk, sizeof(fd_replay_txn_executed_t), 0UL );
  FD_TEST( ctx->txn_committed && !memcmp( ctx->executed_txn_sig, txn_sig, FD_TXN_SIGNATURE_SZ ) );
  after_frag( ctx, in_idx, 0UL, REPLAY_SIG_TXN_EXECUTED, sizeof(fd_replay_txn_executed_t), 0UL, 0UL, NULL );
  FD_TEST( test_delete_call_cnt==delete_cnt+1UL && !memcmp( test_delete_last_sig, txn_sig, FD_TXN_SIGNATURE_SZ ) );
  FD_TEST( FD_MCNT_GET( PACK, TXN_DROPPED_ALREADY_EXECUTED )==executed_cnt+1UL );
  /* An uncommittable execution deletes nothing. */
  executed->is_committable = 0;
  during_frag( ctx, in_idx, 0UL, REPLAY_SIG_TXN_EXECUTED, chunk, sizeof(fd_replay_txn_executed_t), 0UL );
  after_frag( ctx, in_idx, 0UL, REPLAY_SIG_TXN_EXECUTED, sizeof(fd_replay_txn_executed_t), 0UL, 0UL, NULL );
  FD_TEST( !ctx->txn_committed && test_delete_call_cnt==delete_cnt+1UL );
  test_delete_use_real_pack = use_real_pack;

  fd_pack_delete( fd_pack_leave( ctx->pack ) );
  while( test_pack_init_alloc_cnt ) free( test_pack_init_allocs[ --test_pack_init_alloc_cnt ] );
}

/* Build a wire-format legacy transaction with System Allocate instructions
   so it parses through fd_txn_parse and exercises fd_pack_compute_cost. */
static ulong
test_pack_tile_make_sys_alloc_wire( uchar *       out,
                                    uint          seq_id,
                                    ulong const * spaces,
                                    ulong         instr_cnt ) {
  uchar * p = out;
  *(p++) = 1U; /* sig cnt */
  test_pack_tile_fill_sig( p, (uchar)seq_id );
  FD_STORE( uint, p+60UL, seq_id );
  p += FD_TXN_SIGNATURE_SZ;
  *(p++) = 1U; /* num_required_signatures */
  *(p++) = 0U; /* num_readonly_signed */
  *(p++) = 1U; /* num_readonly_unsigned (System program) */
  *(p++) = 2U; /* acct_addr_cnt */
  fd_memset( p, 0x33, 32UL );
  FD_STORE( uint, p, seq_id );
  p += 32UL;
  fd_memset( p, 0x00, 32UL ); /* System program */
  p += 32UL;
  fd_memset( p, 0x55, 32UL ); /* recent blockhash */
  p += 32UL;
  *(p++) = (uchar)instr_cnt;
  for( ulong k=0UL; k<instr_cnt; k++ ) {
    *(p++) = 1U;  /* program_id = System program */
    *(p++) = 1U;  /* acct_cnt */
    *(p++) = 0U;  /* acct 0 = payer */
    *(p++) = 12U; /* data_sz = 4B disc + 8B space */
    FD_STORE( uint,  p,      8U ); /* System::Allocate */
    FD_STORE( ulong, p+4UL,  spaces[ k ] );
    p += 12UL;
  }
  return (ulong)(p - out);
}

static void
test_pack_callbacks_insert_sys_alloc( test_pack_callbacks_t * e,
                                      uint                    seq_id,
                                      ulong                   target_slot,
                                      ulong const *           spaces,
                                      ulong                   instr_cnt ) {
  uchar wire[ FD_TXN_MTU ];
  ulong wire_sz = test_pack_tile_make_sys_alloc_wire( wire, seq_id, spaces, instr_cnt );
  uchar resolved[ FD_TPU_RESOLVED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  ulong leader_slot = e->h->ctx->leader_slot;
  ulong sz = test_pack_tile_prepare_resolv_frag( e->h, resolved, wire, wire_sz, FD_TXN_M_TPU_SOURCE_BAM, 100UL );
  e->h->ctx->leader_slot = leader_slot;
  fd_txn_m_t * m = (fd_txn_m_t *)resolved;
  m->bam.max_schedule_slot = target_slot;
  m->bam.seq_id = seq_id;
  m->bam.scheduler_gen = 9U;
  m->bam.ownership_gen = e->h->ctx->bam_ownership_gen;
  m->bam.txn_cnt = 1U;
  m->bam.revert_on_error = 1U;
  m->block_engine.bundle_id = (ulong)seq_id + 1UL;
  m->block_engine.bundle_txn_cnt = 1UL;
  during_frag( e->h->ctx, 0UL, 0UL, 100UL, 0UL, sz, 0UL );
  after_frag( e->h->ctx, 0UL, 0UL, 100UL, sz, 0UL, 0UL, &e->h->out->stem );
}

/* When bam_work or pending_bundles (pack_depth/2) is full of slot-deferred
   batches (e.g. pre-failure allocs after the 100 MB block cap is full),
   admitting a fresh batch evicts the oldest deferred batch with
   CONTAINER_FULL and lets the fresh batch schedule.  When full of live
   batches, newcomers still reject. */
static void
test_pack_tile_bam_full_tracking_evicts_deferred( void ) {
  ulong const TEN_MIB = 10UL*1024UL*1024UL;
  ulong const two_valid[ 2 ] = { TEN_MIB, TEN_MIB };
  ulong const mixed3[ 3 ]    = { TEN_MIB, TEN_MIB, TEN_MIB+1UL };

  test_pack_callbacks_t e[1];
  fd_pack_ctx_t * ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  /* Match production geometry where pack_depth > bam_work_max. */
  fd_pack_delete( fd_pack_leave( ctx->pack ) );
  free( e->pack_mem );
  ctx->pack = test_pack_tile_real_pack_new( 64UL, 2UL, e->rng, &e->pack_mem );
  test_pack_callbacks_leader( e, 104UL );

  /* Fill 100 MB block allocation cap past 80 MiB (4 x 20 MiB, leaving <20 MiB). */
  for( uint k=0U; k<4U; k++ ) {
    test_pack_callbacks_insert_sys_alloc( e, 100U+k, 104UL, two_valid, 2UL );
    test_pack_callbacks_step( e );
    FD_TEST( test_pack_callbacks_dispatch_count( e )==(ulong)(k+1U) );
    e->busy[ 0 ] = ctx->execle_expect[ 0 ];
    e->busy[ 1 ] = ctx->execle_expect[ 1 ];
    test_pack_callbacks_step( e );
  }
  FD_TEST( ctx->bam_work_cnt==0UL && !test_pack_tile_result_cnt( e->h ) );

  /* Fill bam_work with deferred [10M, 10M, 10M+1] batches. */
  for( uint k=0U; k<TEST_PACK_TILE_BAM_WORK_CAP; k++ ) {
    test_pack_callbacks_insert_sys_alloc( e, 200U+k, 104UL, mixed3, 3UL );
  }
  FD_TEST( ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  for( ulong s=0UL; s<TEST_PACK_TILE_BAM_WORK_CAP*FD_PACK_BUNDLE_SKIP_CNT+2UL; s++ ) {
    test_pack_callbacks_step( e );
  }
  FD_TEST( test_pack_callbacks_dispatch_count( e )==4UL );
  FD_TEST( ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( !test_pack_tile_result_cnt( e->h ) );

  /* Fresh 0-alloc BAM transfer evicts oldest deferred batch (seq 200),
     admits seq 300, and dispatches seq 300 on the next step. */
  test_pack_callbacks_insert( e, 300U, 104UL, 1 );
  FD_TEST( ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( ctx->bam_tracking_rejected_cnt==0UL );
  FD_TEST( ctx->bam_work_item_stage_cnt[ FD_METRICS_ENUM_PACK_BAM_WORK_STATE_V_PENDING_EVICTED_IDX ]==1UL );
  FD_TEST( test_pack_tile_result_cnt( e->h )==1UL );
  test_pack_tile_assert_last_result( e->h, 200U, 104UL, 1U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );

  test_pack_callbacks_step( e );
  FD_TEST( test_pack_callbacks_dispatch_count( e )==5UL );
  fd_microblock_execle_trailer_t const * trailer;
  fd_txn_e_t const * dispatched = test_pack_callbacks_output( e, 4UL, &trailer );
  FD_TEST( dispatched->bam.seq_id==300U && ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP-1UL );
  test_pack_callbacks_delete( e );

  /* Live full bam_work (no deferred batches) still rejects the newcomer. */
  ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  fd_pack_delete( fd_pack_leave( ctx->pack ) );
  free( e->pack_mem );
  ctx->pack = test_pack_tile_real_pack_new( 64UL, 2UL, e->rng, &e->pack_mem );
  test_pack_callbacks_leader( e, 104UL );
  for( uint k=0U; k<TEST_PACK_TILE_BAM_WORK_CAP; k++ ) {
    test_pack_callbacks_insert( e, 400U+k, 104UL, 1 );
  }
  FD_TEST( ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  test_pack_callbacks_insert( e, 499U, 104UL, 1 );
  FD_TEST( ctx->bam_work_cnt==TEST_PACK_TILE_BAM_WORK_CAP );
  FD_TEST( ctx->bam_tracking_rejected_cnt==1UL );
  FD_TEST( test_pack_tile_result_cnt( e->h )==1UL );
  test_pack_tile_assert_last_result( e->h, 499U, 104UL, 1U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );
  test_pack_callbacks_delete( e );

  /* Half-depth pending_bundles cap (pack_depth/2 = 4 < bam_work_max = 8):
     deferred batches hitting pack_depth/2 evict before insert_bundle_fini
     instead of rejecting the newcomer with REJECT_PRIORITY. */
  ctx = test_pack_callbacks_new( e, FD_PACK_STRATEGY_BALANCED );
  test_pack_callbacks_leader( e, 104UL );
  for( uint k=0U; k<4U; k++ ) {
    test_pack_callbacks_insert_sys_alloc( e, 500U+k, 104UL, two_valid, 2UL );
    test_pack_callbacks_step( e );
    FD_TEST( test_pack_callbacks_dispatch_count( e )==(ulong)(k+1U) );
    e->busy[ 0 ] = ctx->execle_expect[ 0 ];
    e->busy[ 1 ] = ctx->execle_expect[ 1 ];
    test_pack_callbacks_step( e );
  }
  for( uint k=0U; k<4U; k++ ) {
    test_pack_callbacks_insert_sys_alloc( e, 600U+k, 104UL, mixed3, 3UL );
  }
  for( ulong s=0UL; s<4UL*FD_PACK_BUNDLE_SKIP_CNT+2UL; s++ ) {
    test_pack_callbacks_step( e );
  }
  FD_TEST( ctx->bam_work_cnt==4UL && !test_pack_tile_result_cnt( e->h ) );

  test_pack_callbacks_insert( e, 700U, 104UL, 1 );
  FD_TEST( ctx->bam_work_cnt==4UL );
  FD_TEST( ctx->bam_tracking_rejected_cnt==0UL );
  FD_TEST( test_pack_tile_result_cnt( e->h )==1UL );
  test_pack_tile_assert_last_result( e->h, 600U, 104UL, 1U, FD_BAM_SCHED_ERR_CONTAINER_FULL, 0U );

  test_pack_callbacks_step( e );
  FD_TEST( test_pack_callbacks_dispatch_count( e )==5UL );
  dispatched = test_pack_callbacks_output( e, 4UL, &trailer );
  FD_TEST( dispatched->bam.seq_id==700U && ctx->bam_work_cnt==3UL );
  test_pack_callbacks_delete( e );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  /* Calibrate the tick rate in ~1 ms instead of ~0.5 s. */
  fd_tempo_tick_per_ns_dev( NULL );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );

  test_pack_tile_bam_unscheduled_metric();
  test_pack_tile_bam_end_slot_hook_off_without_bam();
  test_pack_tile_bam_end_slot_fast_leader_handover();
  test_pack_tile_bam_disabled_zero_capacity();
  test_pack_tile_unprivileged_init_maps_replay_feedback();
  test_pack_tile_unprivileged_init_enables_bam();
  test_pack_tile_bam_activation_purges_block_engine_bundles();
  test_pack_tile_bam_retired_work_unblocks_normal_crank();
  test_pack_tile_bam_tpu_dropped_until_deactivation();
  test_pack_tile_bam_deactivation_retires_pending_work();
  test_pack_tile_bam_activation_keeps_early_work();
  test_pack_tile_bam_tpu_drop_between_bam_members();

  test_pack_tile_bam_target_slot_callbacks();
  test_pack_tile_block_engine_bundle_straddles_slot_end();
  test_pack_tile_bam_secondary_callbacks();
  test_pack_tile_bam_conflict_lookahead_callbacks();
  test_pack_tile_bam_duplicate_callbacks();
  test_pack_tile_bam_ordinal_wrap_retires_every_dispatched_batch();
  test_pack_tile_retention_callbacks();
  test_pack_tile_bam_blockhash_height_is_not_validity();
  test_pack_tile_bam_closed_admission_callbacks();
  test_pack_tile_bam_results_publish_while_skipping();
  test_pack_tile_bam_initializer_generation_callbacks();
  test_pack_tile_bam_readiness_identity_and_mode();
  test_pack_tile_bam_partial_close_reports_outside_slot();
  test_pack_tile_bam_expired_head_refreshes_crank_readiness();
  test_pack_tile_bam_crank_binds_dispatch_to_builder();
  test_pack_tile_bam_activation_requires_bam_crank();
  test_pack_tile_bam_crank_recertifies_each_slot();
  test_pack_tile_bam_deleted_initializer_restores_crank_state();

  test_pack_tile_bam_leader_state_is_rate_limited();
  test_pack_tile_bam_work_tracking_mutations();
  test_pack_tile_bam_signature_prefix_collision();
  test_pack_tile_bam_signature_prefix_spread();
  test_pack_tile_bam_pack_evicted_bundle_is_reconciled();
  test_pack_tile_bam_sig0_shared_with_untracked_pack_txn_is_accepted();
  test_pack_tile_bam_overlapping_bundle_leading_sig_is_accepted();
  test_pack_tile_bam_scheduling_retires_work();
  test_pack_tile_bam_scheduling_frees_capacity();
  test_pack_tile_bam_overlapping_signature_poc_regression();
  test_pack_tile_bam_old_member_does_not_override_missed_target();
  test_pack_tile_bam_stale_pending_work_results_fifo();
  test_pack_tile_bam_pending_duplicate_before_insert( 10U, 0U, 100UL );
  test_pack_tile_bam_pending_duplicate_before_insert( 10U, 0U, 101UL );
  test_pack_tile_bam_pending_duplicate_before_insert( 11U, 0U, 101UL );
  test_pack_tile_bam_pending_duplicate_before_insert( 11U, 0U, 100UL );
  test_pack_tile_bam_pending_duplicate_before_insert( 10U, 1U, 100UL );
  test_pack_tile_bam_result_dcache_wrap_preserves_order();
  test_pack_tile_bam_result_mapping_insert_reject();
  test_pack_tile_bam_result_mapping_tracking_reject();
  test_pack_tile_bam_atomic_abandon_result_mapping();
  test_pack_tile_bam_preprocess_marker_has_one_terminal_owner();
  test_pack_tile_bam_results_publish_immediately();
  test_pack_tile_bam_ownership_generation_retirement_barrier();
  test_pack_tile_preserves_first_seen_and_stamps_pack_arrival();
  test_pack_tile_bam_disable_retires_pending_before_override_clear();
  test_pack_tile_bam_override_drops_normal_ingress();
  test_pack_tile_bam_override_edge_mid_frag_keeps_txn();
  test_pack_tile_bam_override_drops_block_engine_bundles( 1 );
  test_pack_tile_bam_override_drops_block_engine_bundles( 0 );
  test_pack_tile_bam_block_engine_bundle_reopens_after_cancel();
  test_pack_tile_non_bam_block_engine_bundle_as_upstream();
  test_pack_tile_bam_override_after_frag_cancels_block_engine_bundle();
  test_pack_tile_bam_fee_meta_seqlock_keeps_last_snapshot();
  test_pack_tile_bam_mode_edges_retire_pending_initializer();
  test_pack_tile_bam_missing_builder_cfg_accepted();
  test_pack_tile_bam_v1_signature_lifecycle();
  test_pack_tile_bam_full_tracking_evicts_deferred();

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
