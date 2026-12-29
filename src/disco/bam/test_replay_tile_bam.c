/* BAM preserves upstream Alpenglow leader deadlines with BAM enabled
   or disabled in the topology and reports the effective slot duration.  Reuse the upstream
   replay harness without running its tests. */

#define main test_replay_tile_main
#include "../../discof/replay/test_replay_tile.c"
#undef main

static ulong *
bam_status_new( ulong status ) {
  static uchar mem[ FD_FSEQ_FOOTPRINT ] __attribute__((aligned(FD_FSEQ_ALIGN)));
  return fd_fseq_join( fd_fseq_new( mem, status ) );
}

/* While BAM is active, replay ignores an optimistic parent and leads
   from ParentReady, so BAM has the whole first slot.  Without BAM, or
   with it inactive, the slot starts early and its time runs from the
   parent's freeze. */

static void
test_flh_bam_waits_for_parent_ready( fd_wksp_t * wksp ) {
  static fd_replay_tile_t ctx[1];
  ulong * const status[3] = { NULL, bam_status_new( 0UL ), NULL };
  long const frozen_ns = 10000000000L, ready_ns = frozen_ns+80000000L;
  for( int c=0; c<3; c++ ) { /* no BAM, BAM inactive, BAM active */
    int active = c==2;
    fd_wksp_reset( wksp, 42U );
    fd_hash_t root_id = { .ul = { 0xBEEFUL } };
    fd_hash_t id3     = { .ul = { 203UL } };
    fd_bank_t * b3 = setup_flh_ctx( ctx, wksp, &root_id, &id3 );
    b3->block_completed_nanos = frozen_ns;
    fd_clock_tile_set( ctx->clock, frozen_ns );
    ctx->bam_status_fseq = active ? bam_status_new( FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE ) : status[c];

    ulong seq = test_stem_seqs[ ctx->replay_out->idx ];
    deliver_optimistic( ctx, b3 );
    FD_TEST( ctx->is_leader==!active && ctx->leader_parent_unconfirmed==!active );

    ulong chunk = ctx->in[ TEST_VOTOR_IN_IDX ].chunk0;
    *(fd_votor_leader_t *)fd_chunk_to_laddr( ctx->in[ TEST_VOTOR_IN_IDX ].mem, chunk ) =
        (fd_votor_leader_t){ .slot = 4UL, .parent_slot = 3UL, .parent_block_id = id3, .parent_ready_ns = ready_ns };
    fd_clock_tile_set( ctx->clock, ready_ns );
    FD_TEST( !returnable_frag( ctx, TEST_VOTOR_IN_IDX, 0UL, FD_VOTOR_SIG_LEADER, chunk, sizeof(fd_votor_msg_t), 0UL, 0UL, 0UL, test_stem ) );
    FD_TEST( ctx->is_leader && !ctx->leader_parent_unconfirmed );
    FD_TEST( count_sig( ctx, seq, REPLAY_SIG_BECAME_LEADER )==1UL && count_sig( ctx, seq, REPLAY_SIG_CONFIRM_PARENT )==(ulong)!active );
    fd_became_leader_t const * became = last_sig( ctx, seq, REPLAY_SIG_BECAME_LEADER );
    FD_TEST( became->slot==4UL && became->parent_unconfirmed==!active );
    FD_TEST( became->slot_end_ns==( active ? ready_ns : frozen_ns ) + (long)ctx->leader_bank->f.slot_params.ns_per_slot
                                  - (long)FD_TARGET_SLOT_ADJUSTMENT_NS - FD_TIME_TO_COMPLETE_BROADCAST_NS );
    FD_LOG_NOTICE(( "bam active %d: %ld ms of the first slot left at ParentReady", active, ( became->slot_end_ns-ready_ns )/1000000L ));
  }
  FD_LOG_NOTICE(( "pass: test_flh_bam_waits_for_parent_ready" ));
}

/* Under Alpenglow, BAM does not change slot timing: with or without BAM a
   block ends at its ParentReady deadline less the production buffer and
   broadcast reserve, as Agave's block_timeout and the BAM node's pacer
   assume, with the adjusted tick duration. */

static void
test_ag_bam_slot_timing( fd_wksp_t * wksp ) {
  static uchar metrics_scratch[ FD_METRICS_FOOTPRINT( 0UL ) ] __attribute__((aligned(FD_METRICS_ALIGN)));
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );
  static fd_replay_tile_t ctx[1];
  for( uint enable=0U; enable<=1U; enable++ ) {
    fd_wksp_reset( wksp, 42U );
    setup_ctx( ctx, wksp );
    fd_hash_t parent_dmr = { .ul = { 0xBA0000UL+enable } };
    setup_ag_root( ctx, &parent_dmr );
    setup_votor_input( ctx, wksp );
    ctx->bam_status_fseq          = enable ? bam_status_new( 0UL ) : NULL;
    mock_leader_for_slot_override  = 1; /* we lead the slot below */
    mock_leader_schedule_loaded    = 1;
    mock_slot_leader               = ctx->identity_pubkey[ 0 ];

    long const window_start = 10000000000L; /* votor's ParentReady time */
    fd_clock_tile_set( ctx->clock, window_start+150000000L );
    ctx->next_leader_slot = FD_VOTOR_SLOTS_PER_WINDOW;
    *ctx->votor_leader = (fd_votor_leader_t){ .slot = FD_VOTOR_SLOTS_PER_WINDOW, .parent_slot = 0UL, .parent_block_id = parent_dmr, .parent_ready_ns = window_start };
    ulong out_idx = ctx->replay_out->idx;
    ulong seq     = test_stem_seqs[ out_idx ];
    FD_TEST( try_become_leader( ctx, test_stem, FD_METRICS_SAMPLE_REASON_LEADER_START, 0UL ) );
    fd_frag_meta_t const * meta = test_stem_mcaches[ out_idx ] + fd_mcache_line_idx( seq, test_stem_depths[ out_idx ] );
    FD_TEST( meta->sig==REPLAY_SIG_BECAME_LEADER );
    fd_became_leader_t const * leader = fd_chunk_to_laddr_const( ctx->replay_out->mem, meta->chunk );
    fd_slot_params_t const *   params = &ctx->leader_bank->f.slot_params;
    FD_TEST( leader->slot_end_ns==window_start+(long)params->ns_per_slot-(long)FD_TARGET_SLOT_ADJUSTMENT_NS-FD_TIME_TO_COMPLETE_BROADCAST_NS );
    FD_TEST( leader->tick_duration_ns==params->ns_per_slot_adjusted/leader->ticks_per_slot );

    /* The gauge follows the current epoch info. */
    ctx->ns_per_slot      = params->ns_per_slot; /* as refresh_epoch_info */
    FD_MGAUGE_SET( REPLAY, SLOT_DURATION_NANOS, 0UL );
    metrics_write( ctx ); /* reaches replay_bam_metrics_write through its hook */
    FD_TEST( FD_MGAUGE_GET( REPLAY, SLOT_DURATION_NANOS )==(enable ? params->ns_per_slot_adjusted : 0UL) );
  }
  FD_LOG_NOTICE(( "pass: test_ag_bam_slot_timing" ));
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  /* Calibrate the tick rate in ~1 ms instead of ~0.5 s. */
  fd_tempo_tick_per_ns_dev( NULL );

  char const * _page_sz = fd_env_strip_cmdline_cstr ( &argc, &argv, "--page-sz",  NULL, "normal"                 );
  ulong        page_cnt = fd_env_strip_cmdline_ulong( &argc, &argv, "--page-cnt", NULL, 65536UL                  );
  ulong        numa_idx = fd_env_strip_cmdline_ulong( &argc, &argv, "--numa-idx", NULL, fd_shmem_numa_idx( 0UL ) );
  fd_wksp_t * wksp      = fd_wksp_new_anonymous( fd_cstr_to_shmem_page_sz( _page_sz ), page_cnt, fd_shmem_cpu_idx( numa_idx ), "wksp", 0UL );
  FD_TEST( wksp );

  test_ag_bam_slot_timing( wksp );
  test_flh_bam_waits_for_parent_ready( wksp );

  FD_TEST( mock_store_view_success_cnt==mock_store_view_release_cnt );

  fd_wksp_delete_anonymous( wksp );
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
