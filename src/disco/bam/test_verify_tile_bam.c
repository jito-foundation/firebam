/* test_verify_tile_bam covers the verify tile's bam_verif input: verify
   tiles take it round robin, every BAM frag is published with its
   bam_verif seq plus one as sig (dedup restores bam_verif order), and a
   BAM txn that fails is forwarded as a preprocess_failed marker for
   pack instead of being dropped.  Uses libc malloc like
   test_verify_tile. */

#define FD_TILE_TEST
#include "../verify/fd_verify_tile.c"
#include "../topo/fd_topob.h"
#include "fd_bam_vote.h"
#include <stdlib.h>

#define TCACHE_DEPTH (128UL)
#define LINK_DEPTH   (16UL)

#define TEST_ALLOC_MAX (16UL)
static void * test_allocs[ TEST_ALLOC_MAX ];
static ulong  test_alloc_cnt;

static void *
test_malloc( ulong align, ulong sz ) {
  FD_TEST( test_alloc_cnt<TEST_ALLOC_MAX );
  void * p = aligned_alloc( align, fd_ulong_align_up( sz, align ) );
  FD_TEST( p );
  test_allocs[ test_alloc_cnt++ ] = p;
  return p;
}

static void
test_free_all( void ) {
  while( test_alloc_cnt ) free( test_allocs[ --test_alloc_cnt ] );
}

static void
mock_link_create( fd_topo_t *  topo,
                  char const * name ) {
  fd_topo_link_t * link = fd_topob_link( topo, name, "wksp", LINK_DEPTH, FD_TPU_PARSED_MTU, 1UL );
  ulong data_sz = fd_dcache_req_data_sz( FD_TPU_PARSED_MTU, LINK_DEPTH, 1UL, 1 );
  link->mcache  = fd_mcache_join( fd_mcache_new( test_malloc( fd_mcache_align(), fd_mcache_footprint( LINK_DEPTH, 0UL ) ), LINK_DEPTH, 0UL, 0UL ) );
  link->dcache  = fd_dcache_join( fd_dcache_new( test_malloc( fd_dcache_align(), fd_dcache_footprint( data_sz, 0UL ) ), data_sz, 0UL ) );
}

/* The BAM link is declared first so its in idx differs from its
   IN_KIND. */
#define IN_IDX_BAM  0
#define IN_IDX_QUIC 1

static void
test_bam_load_balance( void ) {
  fd_topo_t * topo = fd_topob_new( test_malloc( alignof(fd_topo_t), sizeof(fd_topo_t) ), "verify-bam-test" );
  fd_topob_wksp( topo, "wksp" )->wksp = NULL;
  fd_topo_tile_t * tile = fd_topob_tile( topo, "verify", "wksp", "wksp", 0UL, 0, 0, 0 );
  tile->verify.tcache_depth = TCACHE_DEPTH;
  topo->objs[ tile->tile_obj_id ].offset = (ulong)test_malloc( scratch_align(), scratch_footprint( tile ) );
  mock_link_create( topo, "bam_verif"   );
  mock_link_create( topo, "quic_verify" );
  fd_topob_tile_in( topo, "verify", 0UL, "wksp", "bam_verif",   0UL, 0, 1 );
  fd_topob_tile_in( topo, "verify", 0UL, "wksp", "quic_verify", 0UL, 0, 1 );

  privileged_init( topo, tile );
  unprivileged_init( topo, tile );
  fd_verify_ctx_t * ctx = fd_topo_obj_laddr( topo, tile->tile_obj_id );
  FD_TEST( ctx->in_kind[ IN_IDX_BAM  ]==IN_KIND_BAM  );
  FD_TEST( ctx->in_kind[ IN_IDX_QUIC ]==IN_KIND_QUIC );

  /* Dedup restores bam_verif order, so BAM frags go round robin by seq
     like QUIC packets, whatever their sig (revert_on_error). */
  for( ulong rr_cnt=1UL; rr_cnt<=4UL; rr_cnt+=3UL ) {
    for( ulong rr_idx=0UL; rr_idx<rr_cnt; rr_idx++ ) {
      ctx->round_robin_cnt = rr_cnt;
      ctx->round_robin_idx = rr_idx;
      for( ulong seq=0UL; seq<9UL; seq++ ) {
        for( ulong sig=0UL; sig<2UL; sig++ ) {
          FD_TEST( before_frag( ctx, IN_IDX_BAM,  seq, sig )==((seq%rr_cnt)!=rr_idx) );
          FD_TEST( before_frag( ctx, IN_IDX_QUIC, seq, sig )==((seq%rr_cnt)!=rr_idx) );
        }
      }
    }
  }

  test_free_all();
}

/* Drives after_frag directly on one unreliable output, so publishing
   never touches credits. */
typedef struct {
  fd_verify_ctx_t   ctx[1];
  uchar             dcache[ FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  fd_frag_meta_t    mcache[ 16UL ] __attribute__((aligned(alignof(fd_frag_meta_t))));
  fd_frag_meta_t *  mcaches[ 1 ];
  ulong             seqs[ 1 ];
  ulong             depths[ 1 ];
  int               out_reliable[ 1 ];
  fd_stem_context_t stem[1];
} test_env_t;

static void
test_env_init( test_env_t * env ) {
  fd_memset( env, 0, sizeof(test_env_t) );
  env->ctx->out_mem        = (fd_wksp_t *)env->dcache;
  env->ctx->out_cnt        = 1UL;
  env->ctx->out[ 0 ].wmark = sizeof(env->dcache)/FD_CHUNK_SZ - 1UL;
  env->ctx->batch_sig_max  = FD_ED25519_VERIFIER_GROUP;
  env->mcaches[ 0 ]   = env->mcache;
  env->depths [ 0 ]   = 16UL;
  *env->stem = (fd_stem_context_t){ .mcaches=env->mcaches, .seqs=env->seqs, .depths=env->depths, .out_reliable=env->out_reliable };
}

/* Publishing a verify failure directly races pack's batch result and produces
   two terminal outcomes.  Verify must emit only a preprocessing marker. */
static void
test_bam_atomic_verify_failure_result_owner( void ) {
  static uchar       in_dcache[ FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  static uchar const zeros[ FD_TXN_MAX_SZ ];
  test_env_t env[1];

  /* The members of a batch can land on different verify tiles, so
     verify keeps no batch state: each member, before and after a resend
     of the seq_id, and a non-revert single are checked and published,
     and dedup fails the members after a failed one.  None parses, so
     each is published once as a marker with its parsed txn zeroed.
     during_frag copies each frag from bam_verif to the out_chunk the
     previous publish advanced to.  The first is as large as a parsed
     frag can be, past FD_TPU_RAW_MTU, and leaves nonzero bytes where
     each parsed txn must be zeroed. */
  test_env_init( env );
  env->ctx->in_kind[ IN_IDX_BAM ] = IN_KIND_BAM;
  env->ctx->in[ IN_IDX_BAM ].mem  = (fd_wksp_t *)in_dcache; /* chunk0 and wmark 0: one parsed frag */
  fd_memset( in_dcache, 0xa5, sizeof(in_dcache) );
  for( ulong i=0UL; i<4UL; i++ ) {
    uchar batch_idx = (uchar)( i==1UL );
    _Bool revert    = i<3UL;
    fd_txn_m_t * txnm = (fd_txn_m_t *)in_dcache;
    *txnm = (fd_txn_m_t) {
      .payload_sz = 0U,
      .source_tpu = FD_TXN_M_TPU_SOURCE_BAM,
      .bam = {
        .bundle_id         = revert ? 89UL : 0UL,
        .bundle_txn_cnt    = ( revert && !batch_idx ) ? 2UL : 0UL,
        .max_schedule_slot = 100UL,
        .seq_id            = 88U,
        .txn_cnt           = revert ? 2U : 1U,
        .batch_idx         = batch_idx,
        .revert_on_error   = revert,
      },
    };

    ulong sz = i ? sizeof(fd_txn_m_t) : FD_TPU_PARSED_MTU;
    during_frag( env->ctx, IN_IDX_BAM, 10UL+i, 0UL, 0UL, sz, 0UL );
    txnm = (fd_txn_m_t *)fd_chunk_to_laddr( env->ctx->out_mem, env->ctx->out[ 0 ].chunk );
    FD_TEST( fd_memeq( txnm, in_dcache, sz ) );
    after_frag( env->ctx, IN_IDX_BAM, 10UL+i, 0UL, sz, 0UL, 0UL, env->stem );

    FD_TEST( env->seqs[ 0 ]==i+1UL );
    FD_TEST( env->mcache[ i ].sig==11UL+i );
    FD_TEST( txnm->bam.preprocess_failed && txnm->bam.batch_idx==batch_idx );
    FD_TEST( txnm->bam.seq_id==88U && txnm->txn_t_sz==fd_txn_footprint( 0UL, 0UL ) );
    FD_TEST( fd_memeq( fd_txn_m_txn_t( txnm ), zeros, fd_txn_footprint( 0UL, 0UL ) ) );
    FD_TEST( env->ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_PARSE_FAILED_IDX ]==i+1UL );
    FD_TEST( !env->ctx->bundle_failed && !env->ctx->bundle_id );
    FD_TEST( !env->ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_BUNDLE_PEER_FAILED_IDX ] );
  }

  /* A non-BAM frag keeps upstream's path: this empty one fails to parse
     and is dropped, with no failure marker. */
  *(fd_txn_m_t *)fd_chunk_to_laddr( env->ctx->out_mem, env->ctx->out[ 0 ].chunk ) = (fd_txn_m_t){ .source_tpu = FD_TXN_M_TPU_SOURCE_QUIC };
  after_frag( env->ctx, IN_IDX_QUIC, 0UL, 0UL, sizeof(fd_txn_m_t), 0UL, 0UL, env->stem );
  FD_TEST( env->seqs[ 0 ]==4UL );
}

FD_IMPORT_BINARY( test_sample_vote, "src/disco/pack/sample_vote.bin" );

/* A BAM txn that fails sigverify is forwarded only as a failure marker
   for pack.  Consumers of the verified stream trust the parsed txn,
   so it must not survive.  Uses a real
   vote payload with one signature bit flipped, then the intact vote. */
static void
test_bam_sigverify_failure_drops_parsed_txn( void ) {
  test_env_t env[1];

  FD_TEST( test_sample_vote_sz<=FD_TPU_MTU );

  void * verifier_mem = test_malloc( fd_ed25519_verifier_align(), fd_ed25519_verifier_footprint( FD_VERIFY_ED25519_CACHE_ENT_CNT ) );
  fd_ed25519_verifier_t * verifier = fd_ed25519_verifier_join( fd_ed25519_verifier_new( verifier_mem, FD_VERIFY_ED25519_CACHE_ENT_CNT, 0UL ) );
  FD_TEST( verifier );

  /* One revert batch covers failure before admission, repeated valid
     signatures warming the signer cache, then failure while that
     signer is cached.  Verify keeps no BAM batch state, so the valid
     members after a failed one are published unflagged too. */
  int const bad_sigs[] = { 1, 0, 0, 0, 1 };
  ulong const member_cnt = sizeof(bad_sigs)/sizeof(bad_sigs[0]);
  ulong bad_cnt = 0UL;
  test_env_init( env );
  fd_verify_ctx_t * ctx = env->ctx;
  ctx->verifier = verifier;
  ctx->in_kind[ IN_IDX_BAM ] = IN_KIND_BAM;
  for( ulong member_idx=0UL; member_idx<member_cnt; member_idx++ ) {
    int bad_sig = bad_sigs[ member_idx ];
    bad_cnt += (ulong)bad_sig;

    /* As the bam tile publishes it: payload plus its own parse. */
    fd_txn_m_t * txnm = (fd_txn_m_t *)fd_chunk_to_laddr( ctx->out_mem, ctx->out[ 0 ].chunk );
    *txnm = (fd_txn_m_t) {
      .payload_sz = (ushort)test_sample_vote_sz,
      .source_tpu = FD_TXN_M_TPU_SOURCE_BAM,
      .bam = {
        .bundle_id         = 100UL,
        .bundle_txn_cnt    = member_idx ? 0UL : member_cnt,
        .max_schedule_slot = 100UL,
        .seq_id            = 99U,
        .txn_cnt           = (uchar)member_cnt,
        .batch_idx         = (uchar)member_idx,
        .revert_on_error   = 1U,
      },
    };
    uchar *    payload = fd_txn_m_payload( txnm );
    fd_txn_t * txnt    = fd_txn_m_txn_t( txnm );
    fd_memcpy( payload, test_sample_vote, test_sample_vote_sz );
    txnm->txn_t_sz = (ushort)fd_txn_parse( payload, txnm->payload_sz, txnt, NULL );
    FD_TEST( txnm->txn_t_sz );
    FD_TEST( fd_bam_txn_is_simple_vote( txnt, payload ) );
    if( bad_sig ) payload[ txnt->signature_off ] ^= (uchar)1;

    after_frag( ctx, IN_IDX_BAM, 20UL+member_idx, 0UL, fd_txn_m_realized_footprint( txnm, 1, 0 ), 0UL, 0UL, env->stem );

    FD_TEST( env->seqs[ 0 ]==member_idx+1UL );
    FD_TEST( env->mcache[ member_idx ].sig==21UL+member_idx );
    FD_TEST( env->mcache[ member_idx ].sz==fd_txn_m_realized_footprint( txnm, 1, 0 ) );
    FD_TEST( txnm->payload_sz==test_sample_vote_sz );
    FD_TEST( txnm->bam.seq_id==99U && txnm->bam.batch_idx==member_idx );
    FD_TEST( ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_SIGNATURE_FAILED_IDX ]==bad_cnt );
    FD_TEST( ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_SUCCESS_IDX ]==member_idx+1UL-bad_cnt );
    FD_TEST( !!txnm->bam.preprocess_failed==bad_sig );
    if( bad_sig ) {
      FD_TEST( txnm->txn_t_sz==fd_txn_footprint( 0UL, 0UL ) );
      FD_TEST( !fd_bam_txn_is_simple_vote( fd_txn_m_txn_t_const( txnm ), fd_txn_m_payload_const( txnm ) ) );
    } else {
      FD_TEST( fd_bam_txn_is_simple_vote( fd_txn_m_txn_t_const( txnm ), fd_txn_m_payload_const( txnm ) ) );
    }
  }
  FD_TEST( !ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_BUNDLE_PEER_FAILED_IDX ] );

  FD_TEST( fd_ed25519_verifier_insert_cnt( verifier )>0UL );
  FD_TEST( fd_ed25519_verifier_hit_cnt( verifier )>0UL );

  /* Non-BAM frags keep upstream's path, which parses the payload itself. */
  struct { ulong bundle_id; ulong success_cnt; ulong dedup_cnt; } const non_bam[] = {
    { 0UL, 1UL, 0UL }, /* a QUIC vote is verified and published */
    { 0UL, 1UL, 1UL }, /* its resend is dropped by the HA dedup tcache */
    { 5UL, 2UL, 1UL }, /* a Block Engine bundle member skips that tcache */
  };
  fd_tcache_t * tcache = fd_tcache_join( fd_tcache_new( test_malloc( fd_tcache_align(), fd_tcache_footprint( TCACHE_DEPTH, 0UL ) ), TCACHE_DEPTH, 0UL ) );
  test_env_init( env );
  ctx->verifier       = verifier;
  ctx->tcache_depth   = fd_tcache_depth       ( tcache );
  ctx->tcache_map_cnt = fd_tcache_map_cnt     ( tcache );
  ctx->tcache_sync    = fd_tcache_oldest_laddr( tcache );
  ctx->tcache_ring    = fd_tcache_ring_laddr  ( tcache );
  ctx->tcache_map     = fd_tcache_map_laddr   ( tcache );
  for( ulong i=0UL; i<3UL; i++ ) {
    ulong        chunk = ctx->out[ 0 ].chunk;
    fd_txn_m_t * txnm  = (fd_txn_m_t *)fd_chunk_to_laddr( ctx->out_mem, chunk );
    *txnm = (fd_txn_m_t) {
      .payload_sz   = (ushort)test_sample_vote_sz,
      .source_tpu   = non_bam[ i ].bundle_id ? FD_TXN_M_TPU_SOURCE_BUNDLE : FD_TXN_M_TPU_SOURCE_QUIC,
      .block_engine = { .bundle_id = non_bam[ i ].bundle_id, .bundle_txn_cnt = (ulong)!!non_bam[ i ].bundle_id },
    };
    fd_memcpy( fd_txn_m_payload( txnm ), test_sample_vote, test_sample_vote_sz );

    after_frag( ctx, IN_IDX_QUIC, 0UL, 0UL, sizeof(fd_txn_m_t)+test_sample_vote_sz, 0UL, 0UL, env->stem );
    batch_flush( ctx, env->stem, 0UL ); /* upstream publishes verified batches */

    FD_TEST( ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_SUCCESS_IDX       ]==non_bam[ i ].success_cnt );
    FD_TEST( ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_DUPLICATE_IDX ]==non_bam[ i ].dedup_cnt   );
    FD_TEST( env->seqs[ 0 ]==non_bam[ i ].success_cnt );
    FD_TEST( (ctx->out[ 0 ].chunk!=chunk)==(i!=1UL) );
    if( i!=1UL ) FD_TEST( txnm->txn_t_sz && env->mcache[ i/2UL ].sz==fd_txn_m_realized_footprint( txnm, 1, 0 ) );
  }
  FD_TEST( ctx->bundle_id==5UL );

  FD_TEST( fd_ed25519_verifier_delete( fd_ed25519_verifier_leave( verifier ) )==verifier_mem );
  test_free_all();
}

/* A BAM frag arriving while non-BAM txns wait in a verify batch (as
   with batch_sig_max>1 on AVX512 hosts) is staged in out 0, past any
   queued there.  The batch is published first, a rejected txn
   compacted away, and the BAM frag then moved intact to follow the
   last txn published on out 0, with sig = bam_verif seq + 1.  With
   several dedup tiles the queued txns route by their bytes: here the
   rejected one to out 0 and the valid one to out 1, while BAM frags
   always take out 0 (dedup 0 restores their order). */

#define TEST_INTERLEAVE_FRAG_CNT (8UL)

static void
test_bam_frag_follows_queued_batch( ulong out_cnt ) {
  static struct {
    fd_verify_ctx_t   ctx[1];
    uchar             dcache[ 2UL*TEST_INTERLEAVE_FRAG_CNT*FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
    fd_frag_meta_t    mcache[ 2 ][ 16UL ] __attribute__((aligned(alignof(fd_frag_meta_t))));
    fd_frag_meta_t *  mcaches[ 2 ];
    ulong             seqs[ 2 ];
    ulong             depths[ 2 ];
    int               out_reliable[ 2 ];
    fd_stem_context_t stem[1];
  } env[1];
  static uchar quic_dcache[ FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  static uchar in_dcache  [ FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  static uchar bam_copy   [ FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));

  fd_memset( env, 0, sizeof(env) );
  fd_verify_ctx_t * ctx = env->ctx;
  ulong out_chunk_cnt = TEST_INTERLEAVE_FRAG_CNT*FD_TPU_PARSED_MTU/FD_CHUNK_SZ;
  ctx->out_mem = (fd_wksp_t *)env->dcache;
  ctx->out_cnt = out_cnt;
  for( ulong i=0UL; i<out_cnt; i++ ) {
    ctx->out[ i ] = (fd_verify_out_ctx_t){ .chunk0 = i*out_chunk_cnt, .chunk = i*out_chunk_cnt,
                                           .wmark  = (i+1UL)*out_chunk_cnt - FD_TPU_PARSED_MTU/FD_CHUNK_SZ };
    env->mcaches[ i ] = env->mcache[ i ];
    env->depths [ i ] = 16UL;
  }
  ctx->batch_sig_max       = FD_ED25519_VERIFIER_BATCH;
  ctx->batch_max_age_ticks = LONG_MAX;
  ctx->in_kind[ IN_IDX_BAM  ] = IN_KIND_BAM;
  ctx->in_kind[ IN_IDX_QUIC ] = IN_KIND_QUIC;
  ctx->in[ IN_IDX_BAM  ].mem  = (fd_wksp_t *)in_dcache;   /* chunk0 and wmark 0: one frag each */
  ctx->in[ IN_IDX_QUIC ].mem  = (fd_wksp_t *)quic_dcache;
  *env->stem = (fd_stem_context_t){ .mcaches=env->mcaches, .seqs=env->seqs, .depths=env->depths, .out_reliable=env->out_reliable };

  void * verifier_mem = test_malloc( fd_ed25519_verifier_align(), fd_ed25519_verifier_footprint( FD_VERIFY_ED25519_CACHE_ENT_CNT ) );
  ctx->verifier = fd_ed25519_verifier_join( fd_ed25519_verifier_new( verifier_mem, FD_VERIFY_ED25519_CACHE_ENT_CNT, 0UL ) );
  FD_TEST( ctx->verifier );
  fd_tcache_t * tcache = fd_tcache_join( fd_tcache_new( test_malloc( fd_tcache_align(), fd_tcache_footprint( TCACHE_DEPTH, 0UL ) ), TCACHE_DEPTH, 0UL ) );
  ctx->tcache_depth   = fd_tcache_depth       ( tcache );
  ctx->tcache_map_cnt = fd_tcache_map_cnt     ( tcache );
  ctx->tcache_sync    = fd_tcache_oldest_laddr( tcache );
  ctx->tcache_ring    = fd_tcache_ring_laddr  ( tcache );
  ctx->tcache_map     = fd_tcache_map_laddr   ( tcache );

  /* The sample vote, valid and with a bad signature */
  uchar txn_mem[ FD_TXN_MAX_SZ ] __attribute__((aligned(alignof(fd_txn_t))));
  fd_txn_t * txn = (fd_txn_t *)txn_mem;
  FD_TEST( fd_txn_parse( test_sample_vote, test_sample_vote_sz, txn, NULL ) );
  uchar bad_vote[ FD_TPU_MTU ];
  fd_memcpy( bad_vote, test_sample_vote, test_sample_vote_sz );
  bad_vote[ txn->signature_off ] ^= (uchar)1;
  ulong good_out = out_cnt-1UL;
  if( out_cnt>1UL ) {
    while( fd_verify_dedup_route( bad_vote,         test_sample_vote_sz, ctx->dedup_route_seed, out_cnt )!=0UL ||
           fd_verify_dedup_route( test_sample_vote, test_sample_vote_sz, ctx->dedup_route_seed, out_cnt )!=good_out ) ctx->dedup_route_seed++;
  }

  /* A QUIC vote with a bad signature, then the valid one, wait unpublished */
  for( int bad=1; bad>=0; bad-- ) {
    fd_txn_m_t * txnm = (fd_txn_m_t *)quic_dcache;
    *txnm = (fd_txn_m_t){ .payload_sz = (ushort)test_sample_vote_sz, .source_tpu = FD_TXN_M_TPU_SOURCE_QUIC };
    fd_memcpy( fd_txn_m_payload( txnm ), bad ? bad_vote : test_sample_vote, test_sample_vote_sz );
    during_frag( ctx, IN_IDX_QUIC, 0UL, 0UL, 0UL, sizeof(fd_txn_m_t)+test_sample_vote_sz, 0UL );
    FD_TEST( ctx->cur_out==(bad ? 0UL : good_out) );
    after_frag ( ctx, IN_IDX_QUIC, 0UL, 0UL, sizeof(fd_txn_m_t)+test_sample_vote_sz, 0UL, 0UL, env->stem );
  }
  FD_TEST( ctx->batch_txn_cnt==2UL && !env->seqs[ 0 ] && !env->seqs[ 1 ] );

  /* The valid vote, parsed as the BAM tile does */
  fd_txn_m_t * bam = (fd_txn_m_t *)in_dcache;
  *bam = (fd_txn_m_t){ .payload_sz = (ushort)test_sample_vote_sz, .source_tpu = FD_TXN_M_TPU_SOURCE_BAM,
                       .bam = { .bundle_id = 7UL, .bundle_txn_cnt = 1UL, .seq_id = 6U, .txn_cnt = 1U, .revert_on_error = 1U } };
  fd_memcpy( fd_txn_m_payload( bam ), test_sample_vote, test_sample_vote_sz );
  bam->txn_t_sz = (ushort)fd_txn_parse( fd_txn_m_payload( bam ), bam->payload_sz, fd_txn_m_txn_t( bam ), NULL );
  FD_TEST( bam->txn_t_sz );
  ulong bam_sz = fd_txn_m_realized_footprint( bam, 1, 0 );
  fd_memcpy( bam_copy, in_dcache, bam_sz );

  during_frag( ctx, IN_IDX_BAM, 5UL, 1UL, 0UL, bam_sz, 0UL );
  after_frag ( ctx, IN_IDX_BAM, 5UL, 1UL, bam_sz, 0UL, 0UL, env->stem );

  /* The valid vote is first on its out, compacted over the rejected one */
  fd_frag_meta_t const * quic_meta = &env->mcache[ good_out ][ 0 ];
  FD_TEST( !quic_meta->sig && quic_meta->chunk==ctx->out[ good_out ].chunk0 );
  fd_txn_m_t const * quic = fd_chunk_to_laddr_const( ctx->out_mem, quic_meta->chunk );
  FD_TEST( quic->source_tpu==FD_TXN_M_TPU_SOURCE_QUIC && fd_memeq( fd_txn_m_payload_const( quic ), test_sample_vote, test_sample_vote_sz ) );

  /* The BAM frag follows it on out 0, intact */
  FD_TEST( env->seqs[ 0 ]==(good_out ? 1UL : 2UL) && env->seqs[ 1 ]==(good_out ? 1UL : 0UL) );
  fd_frag_meta_t const * bam_meta = &env->mcache[ 0 ][ env->seqs[ 0 ]-1UL ];
  FD_TEST( bam_meta->sig==6UL && bam_meta->sz==bam_sz );
  FD_TEST( bam_meta->chunk==( good_out ? 0UL : fd_dcache_compact_next( 0UL, quic_meta->sz, 0UL, ctx->out[ 0 ].wmark ) ) );
  fd_txn_m_t const * published = fd_chunk_to_laddr_const( ctx->out_mem, bam_meta->chunk );
  FD_TEST( fd_memeq( published, bam_copy, bam_sz ) && !published->bam.preprocess_failed );
  FD_TEST( ctx->out[ 0 ].chunk==fd_dcache_compact_next( bam_meta->chunk, bam_sz, 0UL, ctx->out[ 0 ].wmark ) );
  FD_TEST( ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_SIGNATURE_FAILED_IDX ]==1UL );
  FD_TEST( ctx->metrics.verify_tile_result[ FD_METRICS_ENUM_VERIFY_RESULT_V_SUCCESS_IDX          ]==2UL );
  FD_TEST( !ctx->batch_txn_cnt && !ctx->batch_sig_cnt );

  FD_TEST( fd_ed25519_verifier_delete( fd_ed25519_verifier_leave( ctx->verifier ) )==verifier_mem );
  test_free_all();
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  /* Sandbox policy is covered by test_verify_tile. */
  (void)populate_allowed_seccomp;
  (void)populate_allowed_fds;

  test_bam_load_balance();
  test_bam_atomic_verify_failure_result_owner();
  test_bam_sigverify_failure_drops_parsed_txn();
  test_bam_frag_follows_queued_batch( 1UL );
  test_bam_frag_follows_queued_batch( 2UL );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
