#define fd_tile_dedup test_dedup_tile_unused
#include "../dedup/fd_dedup_tile.c"
#undef fd_tile_dedup

#include <sys/wait.h>
#include <unistd.h>

typedef struct {
  fd_dedup_ctx_t ctx;

  uchar          dcache[ 16UL*FD_TPU_PARSED_MTU ] __attribute__((aligned(FD_CHUNK_ALIGN)));
  fd_frag_meta_t mcache[ 16UL ]                    __attribute__((aligned(alignof(fd_frag_meta_t))));

  fd_frag_meta_t * mcaches[ 1 ];
  ulong            seqs[ 1 ];
  ulong            depths[ 1 ];
  int              out_reliable[ 1 ];
  fd_stem_context_t stem;
} test_env_t;

static void
test_env_init( test_env_t * env ) {
  fd_memset( env, 0, sizeof(test_env_t) );

  env->ctx.in_kind[ 0 ] = IN_KIND_VERIFY;
  env->ctx.out_mem       = (fd_wksp_t *)env->dcache;
  env->ctx.out_chunk0    = 0UL;
  env->ctx.out_wmark     = sizeof(env->dcache)/FD_CHUNK_SZ-1UL;
  env->ctx.out_chunk     = 0UL;

  /* Unreliable output, so publishing never touches credits. */
  env->mcaches[ 0 ] = env->mcache;
  env->depths [ 0 ] = 16UL;
  env->stem = (fd_stem_context_t){ .mcaches=env->mcaches, .seqs=env->seqs, .depths=env->depths, .out_reliable=env->out_reliable };
}

static void
test_publish( test_env_t * env,
              int          is_bam,
              ulong        bundle_id,
              uint         seq_id,
              uchar        txn_cnt,
              uchar        batch_idx,
              uchar        signature,
              int          preprocess_failed ) {
  fd_txn_m_t * txnm = (fd_txn_m_t *)fd_chunk_to_laddr( env->ctx.out_mem, env->ctx.out_chunk );
  *txnm = (fd_txn_m_t) {
    .payload_sz = FD_TXN_SIGNATURE_SZ,
    .txn_t_sz   = (ushort)fd_txn_footprint( 0UL, 0UL ),
    .source_tpu = (uchar)(is_bam ? FD_TXN_M_TPU_SOURCE_BAM : FD_TXN_M_TPU_SOURCE_BUNDLE),
    .bam = {
      .bundle_id         = bundle_id,
      .bundle_txn_cnt    = batch_idx ? 0UL : txn_cnt,
      .seq_id            = seq_id,
      .txn_cnt           = txn_cnt,
      .batch_idx         = batch_idx,
      .revert_on_error   = !!(is_bam && bundle_id),
      .preprocess_failed = !!preprocess_failed,
    },
  };

  fd_memset( fd_txn_m_payload( txnm ), signature, FD_TXN_SIGNATURE_SZ );
  fd_memset( fd_txn_m_txn_t( txnm ), 0, fd_txn_footprint( 0UL, 0UL ) );

  after_frag( &env->ctx, 0UL, 0UL, 0UL, fd_txn_m_realized_footprint( txnm, 1, 0 ), 0UL, 0UL, &env->stem );
}

/* Treating equal BAM and Block Engine IDs as one group suppresses the reset and
   can overflow bundle_idx.  Qualify IDs by source and reset at batch_idx zero. */
static void
test_bam_block_engine_namespace( void ) {
  test_env_t env[ 1 ];

  /* Non-revert BAM work (always a single transaction) has no
     block-engine bundle ID but must still be pinned to resolver 0. */
  test_env_init( env );
  test_publish( env, 1, 0UL, 17U, 1U, 0U, 0x30U, 0 );
  FD_TEST( env->mcache[ fd_mcache_line_idx( env->seqs[ 0 ]-1UL, env->depths[ 0 ] ) ].sig==1UL );

  /* Reusing a raw ID across sources or after a singleton must not carry the
     prior source's bundle index into the next group. */
  struct {
    uint  seq_id;
    uchar bam_cnt;
    uchar be_cnt;
  } const cases[] = {
    {  0U, 5U, 1U },
    { 17U, 1U, 5U },
  };
  for( ulong case_idx=0UL; case_idx<sizeof(cases)/sizeof(cases[0]); case_idx++ ) {
    test_env_init( env );
    uint  seq_id   = cases[ case_idx ].seq_id;
    uchar bam_cnt  = cases[ case_idx ].bam_cnt;
    uchar be_cnt   = cases[ case_idx ].be_cnt;
    ulong bundle_id = (ulong)seq_id+1UL;

    for( uchar i=0U; i<bam_cnt; i++ )
      test_publish( env, 1, bundle_id, seq_id, bam_cnt, i, (uchar)(0x10U+i), 0 );
    for( uchar i=0U; i<be_cnt; i++ )
      test_publish( env, 0, bundle_id, 0U, be_cnt, i, (uchar)(0x20U+i), 0 );

    FD_TEST( env->seqs[ 0 ]==(ulong)bam_cnt+(ulong)be_cnt );
  }

  /* A scheduler can reuse seq_id after a five-member batch.  Carrying the old
     index into the replacement makes its first member index five and aborts. */
  test_env_init( env );
  for( uchar i=0U; i<5U; i++ )
    test_publish( env, 1, 43UL, 42U, 5U, i, (uchar)(0x50U+i), 0 );
  test_publish( env, 1, 43UL, 42U, 1U, 0U, 0x60U, 0 );
  FD_TEST( env->seqs[ 0 ]==6UL );

  /* Equal IDs and equal signatures across sources are not duplicates. */
  test_env_init( env );
  test_publish( env, 1, 18UL, 17U, 1U, 0U, 0x42U, 0 );
  test_publish( env, 0, 18UL, 0U, 1U, 0U, 0x42U, 0 );
  FD_TEST( env->seqs[ 0 ]==2UL );

  /* A failed BAM singleton must not suppress the next block-engine bundle. */
  test_env_init( env );
  test_publish( env, 1, 18UL, 17U, 1U, 0U, 0x42U, 1 );
  test_publish( env, 0, 18UL, 0U, 1U, 0U, 0x43U, 0 );
  FD_TEST( env->seqs[ 0 ]==2UL );
}

static fd_txn_m_t const *
test_last_published( test_env_t const * env,
                     ulong *            sig ) {
  fd_frag_meta_t const * meta = &env->mcache[ fd_mcache_line_idx( env->seqs[ 0 ]-1UL, env->depths[ 0 ] ) ];
  *sig = meta->sig;
  return (fd_txn_m_t const *)fd_chunk_to_laddr_const( env->ctx.out_mem, meta->chunk );
}

/* BAM after_frag: an intra-batch duplicate member is published flagged
   preprocess_failed and fails its batch; a member that failed earlier
   preprocessing is published as is (no result metric) and fails its
   batch; members after a failure are dropped as peer failures; BAM
   singles skip the signature tcache, so a resent signature passes, and
   BAM traffic leaves no tcache entry behind for TPU traffic. */
static void
test_bam_duplicate_and_preprocess_failed( void ) {
  static uchar tcache_mem[ 65536 ] __attribute__((aligned(128)));
  FD_TEST( fd_tcache_footprint( 64UL, 0UL )<=sizeof(tcache_mem) );
  test_env_t env[ 1 ];
  ulong sig;
  ulong * result = env->ctx.metrics.dedup_tile_result;

  /* Duplicate member: A B A B -> A, B published, A published flagged,
     the last B dropped as a peer failure. */
  test_env_init( env );
  uchar const dup_sigs[ 4 ] = { 0x70U, 0x71U, 0x70U, 0x71U };
  for( uchar i=0U; i<4U; i++ ) test_publish( env, 1, 8UL, 7U, 4U, i, dup_sigs[ i ], 0 );
  FD_TEST( env->seqs[ 0 ]==3UL );
  fd_txn_m_t const * txnm = test_last_published( env, &sig );
  FD_TEST( sig==1UL && txnm->bam.preprocess_failed && txnm->bam.batch_idx==2U );
  FD_TEST( result[ FD_METRICS_ENUM_DEDUP_RESULT_V_SUCCESS_IDX ]==2UL );
  FD_TEST( result[ FD_METRICS_ENUM_DEDUP_RESULT_V_DUPLICATE_IDX ]==1UL );
  FD_TEST( result[ FD_METRICS_ENUM_DEDUP_RESULT_V_BUNDLE_PEER_FAILED_IDX ]==1UL );

  /* The next batch, even with a reused seq_id, starts clean. */
  test_publish( env, 1, 8UL, 7U, 1U, 0U, 0x70U, 0 );
  FD_TEST( env->seqs[ 0 ]==4UL );
  txnm = test_last_published( env, &sig );
  FD_TEST( sig==1UL && !txnm->bam.preprocess_failed );

  /* Preprocess failure: A F C -> A, F published, C dropped. */
  test_env_init( env );
  test_publish( env, 1, 10UL, 9U, 3U, 0U, 0x80U, 0 );
  test_publish( env, 1, 10UL, 9U, 3U, 1U, 0x81U, 1 );
  txnm = test_last_published( env, &sig );
  FD_TEST( sig==1UL && txnm->bam.preprocess_failed && txnm->bam.batch_idx==1U );
  test_publish( env, 1, 10UL, 9U, 3U, 2U, 0x82U, 0 );
  FD_TEST( env->seqs[ 0 ]==2UL );
  FD_TEST( result[ FD_METRICS_ENUM_DEDUP_RESULT_V_SUCCESS_IDX ]==1UL );
  FD_TEST( result[ FD_METRICS_ENUM_DEDUP_RESULT_V_DUPLICATE_IDX ]==0UL );
  FD_TEST( result[ FD_METRICS_ENUM_DEDUP_RESULT_V_BUNDLE_PEER_FAILED_IDX ]==1UL );

  /* A failed non-revert single fails nothing else. */
  test_publish( env, 1, 0UL, 11U, 1U, 0U, 0x90U, 1 );
  test_publish( env, 1, 0UL, 12U, 1U, 0U, 0x91U, 0 );
  FD_TEST( env->seqs[ 0 ]==4UL );

  /* Resent BAM singles pass; a TPU transaction with the same signature
     is then still new to the tcache, and its resend is a duplicate. */
  test_env_init( env );
  fd_tcache_t * tcache = fd_tcache_join( fd_tcache_new( tcache_mem, 64UL, 0UL ) );
  FD_TEST( tcache );
  env->ctx.tcache_depth   = fd_tcache_depth       ( tcache );
  env->ctx.tcache_map_cnt = fd_tcache_map_cnt     ( tcache );
  env->ctx.tcache_sync    = fd_tcache_oldest_laddr( tcache );
  env->ctx.tcache_ring    = fd_tcache_ring_laddr  ( tcache );
  env->ctx.tcache_map     = fd_tcache_map_laddr   ( tcache );
  env->ctx.hashmap_seed   = 1234UL;
  test_publish( env, 1, 0UL, 20U, 1U, 0U, 0xA0U, 0 );
  test_publish( env, 1, 0UL, 21U, 1U, 0U, 0xA0U, 0 );
  FD_TEST( env->seqs[ 0 ]==2UL );
  for( ulong i=0UL; i<2UL; i++ ) {
    fd_txn_m_t * tpu = (fd_txn_m_t *)fd_chunk_to_laddr( env->ctx.out_mem, env->ctx.out_chunk );
    *tpu = (fd_txn_m_t){ .payload_sz=FD_TXN_SIGNATURE_SZ, .txn_t_sz=(ushort)fd_txn_footprint( 0UL, 0UL ),
                         .source_tpu=FD_TXN_M_TPU_SOURCE_QUIC };
    fd_memset( fd_txn_m_payload( tpu ), 0xA0, FD_TXN_SIGNATURE_SZ );
    fd_memset( fd_txn_m_txn_t( tpu ), 0, fd_txn_footprint( 0UL, 0UL ) );
    after_frag( &env->ctx, 0UL, 0UL, 0UL, fd_txn_m_realized_footprint( tpu, 1, 0 ), 0UL, 0UL, &env->stem );
  }
  FD_TEST( env->seqs[ 0 ]==3UL );
  (void)test_last_published( env, &sig );
  FD_TEST( sig==0UL );
  FD_TEST( result[ FD_METRICS_ENUM_DEDUP_RESULT_V_DUPLICATE_IDX ]==1UL );
  FD_TEST( fd_tcache_leave( tcache ) );
}

/* Exit status of a child offering dedup bam_verif frag bam_seq on in_idx */
static int
test_bam_order_exit_status( fd_dedup_ctx_t * ctx,
                            ulong            in_idx,
                            ulong            bam_seq ) {
  pid_t pid = fork();
  FD_TEST( pid>=0 );
  if( !pid ) {
    fd_log_level_core_set( 8 );
    FD_TEST( fd_dedup_tile_bam_before_frag( ctx, in_idx, 0UL, bam_seq+1UL )==-1 );
    _exit( 0 );
  }
  int status;
  FD_TEST( waitpid( pid, &status, 0 )==pid );
  FD_TEST( WIFEXITED( status ) );
  return WEXITSTATUS( status );
}

/* BAM before_frag: verify tiles take bam_verif round robin, so a BAM
   frag (sig = its bam_verif seq plus one) waits on its in until every
   earlier one is admitted.  Other frags never wait or move the
   expected seq. */
static void
test_bam_verify_order( void ) {
  test_env_t env[ 1 ];
  test_env_init( env );
  fd_dedup_ctx_t * ctx = &env->ctx;
  ctx->in_kind[ 1 ] = IN_KIND_VERIFY;
  ctx->in_kind[ 2 ] = IN_KIND_VERIFY;
  ctx->in_kind[ 3 ] = IN_KIND_REPLAY;
  fd_dedup_tile_bam_init( ctx, 4UL );
  FD_TEST( ctx->verify_cnt==3UL && !ctx->bam_seq );

  /* Verify tile i publishes bam_verif frags i and i+3 in order, tile 0
     last.  The frag at the head of an in waits until the frags before
     it are admitted. */
  ulong const published[ 6 ] = { 2UL, 5UL, 1UL, 4UL, 0UL, 3UL };
  ulong in_pub [ 3 ] = { 0UL };
  ulong in_done[ 3 ] = { 0UL };
  ulong admitted = 0UL;
  for( ulong i=0UL; i<6UL; i++ ) {
    in_pub[ published[ i ]%3UL ]++;
    for( int progress=1; progress; ) {
      progress = 0;
      for( ulong in_idx=0UL; in_idx<3UL; in_idx++ ) {
        if( in_done[ in_idx ]==in_pub[ in_idx ] ) continue;
        ulong bam_seq = in_idx+3UL*in_done[ in_idx ];
        int   res     = fd_dedup_tile_bam_before_frag( ctx, in_idx, 0UL, bam_seq+1UL );
        FD_TEST( res==(bam_seq==admitted ? 0 : -1) );
        if( res ) continue;
        in_done[ in_idx ]++;
        admitted++;
        progress = 1;
      }
    }
    FD_TEST( ctx->bam_seq==admitted && admitted==(i<4UL ? 0UL : i==4UL ? 3UL : 6UL) );
  }
  FD_TEST( admitted==6UL );

  /* TPU frags from verify (sig 0) and replay frags go to upstream's
     before_frag while a BAM frag waits: it takes executed txns and
     skips the rest, whatever their sig would mean on a verify in. */
  FD_TEST( fd_dedup_tile_bam_before_frag( ctx, 1UL, 0UL, 8UL )==-1 );
  FD_TEST( fd_dedup_tile_bam_before_frag( ctx, 0UL, 0UL, 0UL )==0 );
  FD_TEST( fd_dedup_tile_bam_before_frag( ctx, 3UL, 0UL, REPLAY_SIG_TXN_EXECUTED )==0 );
  FD_TEST( fd_dedup_tile_bam_before_frag( ctx, 3UL, 0UL, 7UL )==1 );
  FD_TEST( fd_dedup_tile_bam_before_frag( ctx, 3UL, 0UL, 8UL )==1 );
  FD_TEST( ctx->bam_seq==6UL );
  FD_TEST( fd_dedup_tile_bam_before_frag( ctx, 0UL, 0UL, 7UL )==0 );
  FD_TEST( fd_dedup_tile_bam_before_frag( ctx, 1UL, 0UL, 8UL )==0 );
  FD_TEST( ctx->bam_seq==8UL );

  /* Frag 9 can come before 8, but a repeated frag, or one from the
     tile that owes frag 8, means frag 8 will never come. */
  FD_TEST( test_bam_order_exit_status( ctx, 0UL,  9UL )==0 );
  FD_TEST( test_bam_order_exit_status( ctx, 1UL,  7UL )==1 );
  FD_TEST( test_bam_order_exit_status( ctx, 2UL, 11UL )==1 );
  FD_TEST( ctx->bam_seq==8UL );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  test_bam_block_engine_namespace();
  test_bam_duplicate_and_preprocess_failed();
  test_bam_verify_order();
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
