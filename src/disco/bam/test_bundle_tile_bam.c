/* FireBAM bundle tile tests.  test_bundle_tile.c is included verbatim so
   these tests share its tile build; its main is renamed and not run
   here. */

#define main test_bundle_tile_upstream_main
int test_bundle_tile_upstream_main( int argc, char ** argv );
#include "../bundle/test_bundle_tile.c"
#undef main

#include "../bundle/test_bundle_common.c"

/* after_credit recalibrates the tile clock, which upstream's bundle env
   leaves uninitialized.  Initialize it before the keepalive deadlines
   are derived from it.  The tile starts with BAM inactive. */
static fd_bundle_tile_t *
test_bam_bundle_env_create( test_bundle_env_t * env,
                            fd_wksp_t *         wksp,
                            ulong *             bam_status_fseq ) {
  test_bundle_env_create( env, wksp );
  fd_bundle_tile_t * state = env->state;
  fd_clock_tile_init( state->clock );
  FD_TEST( fd_rng_new( state->rng, 0U, 0UL ) );
  FD_TEST( fd_keepalive_init( state->keepalive, state->rng, (long)1e9, (long)1e9, fd_bundle_now( state ) ) );
  state->bam_status_fseq = bam_status_fseq;
  return state;
}

/* Writes a SubscribePackets response with two packets (the message
   test_bundle_client.c delivers directly) to the mock Block Engine
   socket, for the client to publish when it is next stepped. */
static void
test_bam_send_block_engine_packets( test_bundle_env_t * env ) {
  static uchar const msg[] = {
    0x12, 0x13, 0x0a, 0x07, 0x0a, 0x01, 0x48, 0x12,
    0x02, 0x08, 0x01, 0x0a, 0x08, 0x0a, 0x02, 0x48,
    0x48, 0x12, 0x02, 0x08, 0x02
  };
  fd_grpc_client_t * client = env->state->grpc_client;
  uint stream_id = 0U;
  for( ulong i=0UL; i<client->stream_cnt; i++ )
    if( client->streams[ i ]->request_ctx==FD_BUNDLE_CLIENT_REQ_Bundle_SubscribePackets ) stream_id = client->stream_ids[ i ];
  FD_TEST( stream_id );
  struct __attribute__((packed)) {
    fd_h2_frame_hdr_t h2;
    fd_grpc_hdr_t     grpc;
    uchar             msg[ sizeof(msg) ];
  } frame = {
    .h2   = { .typlen = fd_h2_frame_typlen( FD_H2_FRAME_TYPE_DATA, sizeof(fd_grpc_hdr_t)+sizeof(msg) ), .r_stream_id = fd_uint_bswap( stream_id ) },
    .grpc = { .compressed = 0, .msg_sz = fd_uint_bswap( (uint)sizeof(msg) ) },
  };
  fd_memcpy( frame.msg, msg, sizeof(msg) );
  FD_TEST( send( env->server_sock, &frame, sizeof(frame), 0 )==(long)sizeof(frame) );
}

/* While BAM controls the TPU, the bundle tile sleeps as it does without
   upcoming leader slots, closing the Block Engine connection, whatever
   housekeeping decides. */
static void
test_bam_override_sync( fd_wksp_t * wksp ) {
  FD_LOG_NOTICE(( "TEST BAM override sync" ));

  uchar fseq_mem[ FD_FSEQ_FOOTPRINT ] __attribute__((aligned(FD_FSEQ_ALIGN)));
  void * fseq_shmem = fd_fseq_new( fseq_mem, 0UL );
  FD_TEST( fseq_shmem );
  ulong * bam_status_fseq = fd_fseq_join( fseq_shmem );
  FD_TEST( bam_status_fseq );

  /* Without BAM, a step publishes the Block Engine packets waiting on
     the connection. */
  test_bundle_env_t env[1];
  fd_bundle_tile_t * ctx = test_bam_bundle_env_create( env, wksp, bam_status_fseq );
  test_bundle_env_mock_conn( env );
  test_bam_send_block_engine_packets( env );
  ctx->next_step_deadline = 0L;
  int charge_busy = 0;
  before_credit( ctx, env->stem, &charge_busy );
  FD_TEST( env->stem_seqs[ 0 ]==2UL && !ctx->bam_override_active );
  test_bundle_env_destroy( env );

  /* before_credit must observe an activation that occurred since the
     last housekeeping pass before it steps the client, so packets
     waiting then are never published. */
  ctx = test_bam_bundle_env_create( env, wksp, bam_status_fseq );
  test_bundle_env_mock_conn( env );
  test_bam_send_block_engine_packets( env );
  ctx->next_step_deadline = 0L;

  fd_fseq_update( bam_status_fseq, FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE );
  before_credit( ctx, env->stem, &charge_busy );

  FD_TEST( env->stem_seqs[ 0 ]==0UL );
  FD_TEST( ctx->bam_override_active );
  FD_TEST( ctx->tcp_sock==-1 );
  FD_TEST( !ctx->tcp_sock_connected );
  FD_TEST( ctx->sleep_mode && ctx->sleep_check_ns==LONG_MAX && ctx->backoff_until==0L );
  FD_TEST( next_deadline( ctx )==LONG_MAX );

  /* The same boundary handles deactivation. */
  ctx->next_step_deadline = LONG_MAX;
  long before_resume = fd_log_wallclock();
  fd_fseq_update( bam_status_fseq, 0UL );
  before_credit( ctx, env->stem, &charge_busy );
  FD_TEST( !ctx->bam_override_active );
  FD_TEST( !ctx->sleep_mode && !ctx->sleep_check_ns && !ctx->next_step_deadline );
  FD_TEST( ctx->last_bundle_status_log_nanos>=before_resume );
  test_bundle_env_destroy( env );

  /* With replay, next-leader and became-leader announcements are
     latched while BAM keeps the tile asleep.  Deactivation hands them
     back to that schedule. */
  void * keyswitch_mem = fd_wksp_alloc_laddr( wksp, fd_keyswitch_align(), fd_keyswitch_footprint(), 1UL );
  FD_TEST( keyswitch_mem );
  fd_keyswitch_t * keyswitch = fd_keyswitch_join( fd_keyswitch_new( keyswitch_mem, FD_KEYSWITCH_STATE_UNLOCKED ) );
  FD_TEST( keyswitch );
  ctx = test_bam_bundle_env_create( env, wksp, bam_status_fseq );
  void * replay_mem = mock_replay_wksp_new();
  ctx->keyswitch        = keyswitch;
  ctx->replay_in.mem    = replay_mem;
  ctx->replay_in.chunk0 = 0UL;
  ctx->replay_in.wmark  = 1UL;
  ctx->in_kind[ 0 ]     = IN_KIND_REPLAY_OUT;
  ctx->reset_slot       = ULONG_MAX;
  ctx->next_leader_slot = ULONG_MAX;

  fd_fseq_update( bam_status_fseq, FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE );
  before_credit( ctx, env->stem, &charge_busy );
  FD_TEST( ctx->bam_override_active && ctx->sleep_mode && ctx->sleep_check_ns==LONG_MAX );

  inject_replay_frag( ctx, 0UL, 0UL, 100UL, 110UL );
  FD_TEST( ctx->reset_slot==100UL && ctx->next_leader_slot==110UL );
  before_credit( ctx, env->stem, &charge_busy );
  FD_TEST( ctx->sleep_mode && ctx->tcp_sock==-1 );
  fd_became_leader_t * leader = fd_chunk_to_laddr( replay_mem, 1UL );
  fd_memset( leader, 0, sizeof(*leader) );
  leader->slot        = 112UL;
  leader->parent_slot = 108UL;
  during_frag( ctx, 0UL, 0UL, REPLAY_SIG_BECAME_LEADER, 1UL, sizeof(*leader), 0UL );
  after_frag( ctx, 0UL, 0UL, REPLAY_SIG_BECAME_LEADER, sizeof(*leader), 0UL, 0UL, env->stem );
  FD_TEST( ctx->reset_slot==108UL && ctx->next_leader_slot==112UL );
  before_credit( ctx, env->stem, &charge_busy );
  FD_TEST( ctx->sleep_mode && ctx->tcp_sock==-1 );

  /* UNHALT while BAM is active: housekeeping wakes the tile, and the
     next before_credit puts it back to sleep without dialing. */
  ctx->halt_signing = 1;
  fd_keyswitch_state( keyswitch, FD_KEYSWITCH_STATE_UNHALT_PENDING );
  fd_bundle_tile_housekeeping( ctx );
  FD_TEST( !ctx->halt_signing && !ctx->sleep_mode );
  before_credit( ctx, env->stem, &charge_busy );
  FD_TEST( ctx->sleep_mode && ctx->sleep_check_ns==LONG_MAX );
  FD_TEST( ctx->tcp_sock==-1 && next_deadline( ctx )==LONG_MAX );
  fd_bundle_tile_housekeeping( ctx );
  FD_TEST( ctx->sleep_mode );

  /* Deactivation with replay stays asleep until housekeeping rechecks
     the leader schedule: a far leader keeps it asleep, a near one
     wakes it. */
  ctx->next_leader_slot = 1000UL;
  fd_fseq_update( bam_status_fseq, 0UL );
  before_credit( ctx, env->stem, &charge_busy );
  FD_TEST( !ctx->bam_override_active && ctx->sleep_mode && !ctx->sleep_check_ns && !ctx->next_step_deadline );
  FD_TEST( ctx->tcp_sock==-1 );
  fd_bundle_tile_housekeeping( ctx );
  FD_TEST( ctx->sleep_mode && ctx->sleep_check_ns>0L );
  ctx->sleep_check_ns   = 0L;
  ctx->next_leader_slot = 110UL;
  fd_bundle_tile_housekeeping( ctx );
  FD_TEST( !ctx->sleep_mode && !ctx->next_step_deadline );
  test_bundle_env_destroy( env );
  free( replay_mem );
  fd_wksp_free_laddr( fd_keyswitch_delete( fd_keyswitch_leave( keyswitch ) ) );

  FD_TEST( fd_fseq_leave( bam_status_fseq )==fseq_shmem );
  FD_TEST( fd_fseq_delete( fseq_shmem )==fseq_shmem );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  /* Calibrate the tick rate in ~1 ms instead of ~0.5 s. */
  fd_tempo_tick_per_ns_dev( NULL );

  ulong cpu_idx = fd_tile_cpu_id( fd_tile_idx() );
  if( cpu_idx>fd_shmem_cpu_cnt() ) cpu_idx = 0UL;
  /* Transaction V1 raises FD_TPU_PARSED_MTU enough that the 128-entry test
     dcache no longer fits in a 1 MiB workspace. */
  fd_wksp_t * wksp = fd_wksp_new_anonymous( FD_SHMEM_NORMAL_PAGE_SZ, 512UL, fd_shmem_cpu_idx( fd_shmem_numa_idx( cpu_idx ) ), "wksp", 16UL );
  FD_TEST( wksp );

  test_bam_override_sync( wksp );

  fd_wksp_usage_t wksp_usage;
  FD_TEST( fd_wksp_usage( wksp, NULL, 0UL, &wksp_usage ) );
  FD_TEST( wksp_usage.free_cnt==wksp_usage.total_cnt );
  fd_wksp_delete_anonymous( wksp );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
