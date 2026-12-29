#include "../../util/log/fd_log.h"

/* Pack reads the wallclock when it becomes leader, to place the slot's
   start and end on its tick clock.  Bind it to the harness timeline,
   which every adapter call passes in, so that slot timing follows the
   input and replays the same way. */
static long bam_fuzz_pack_now_ns;
#define fd_log_wallclock() (bam_fuzz_pack_now_ns)

/* The tip crank signs its initializer bundles through the sign tile.
   Sign them with the harness identity instead. */
#define fd_keyguard_client_sign bam_fuzz_pack_sign

#define fd_tile_pack bam_fuzz_pack_tile_unused
#include "../pack/fd_pack_tile.c"
#undef fd_tile_pack
#undef fd_keyguard_client_sign
#undef fd_log_wallclock

#include "fuzz_bam_pipeline_stage.h"
#include "../../flamenco/runtime/fd_bank.h"
#include "../../flamenco/runtime/fd_slot_params.h"
#include "../../flamenco/runtime/sysvar/fd_sysvar_epoch_schedule.h"

#define BAM_FUZZ_PACK_IN_RESOLV_IDX   (0UL)
#define BAM_FUZZ_PACK_IN_REPLAY_IDX   (1UL)
#define BAM_FUZZ_PACK_IN_EXECLE_IDX   (2UL)
#define BAM_FUZZ_PACK_MCACHE_DEPTH    (256UL)
#define BAM_FUZZ_PACK_PENDING_TXN_MAX (64UL)
#define BAM_FUZZ_PACK_EXECLE_CNT      (1UL)

/* A tick lasts a millisecond, the step of the harness timeline, so the
   tick pack reports does not depend on how long a call takes. */
#define BAM_FUZZ_PACK_TICKS_PER_SLOT  (64UL)
#define BAM_FUZZ_PACK_TICK_NS         (1000000UL)

#define BAM_FUZZ_PACK_COMMISSION_BPS  (800UL)

static uchar const bam_fuzz_pack_identity_private_key[ 32 ] = { 0x1d };
static uchar       bam_fuzz_pack_identity_public_key [ 32 ];
static fd_sha512_t bam_fuzz_pack_sha_mem[1];
static fd_sha512_t * bam_fuzz_pack_sha;

void
bam_fuzz_pack_sign( fd_keyguard_client_t * client,
                    uchar *                signature,
                    uchar const *          sign_data,
                    ulong                  sign_data_len,
                    int                    sign_type ) {
  (void)client;
  FD_TEST( sign_type==FD_KEYGUARD_SIGN_TYPE_ED25519 );
  fd_ed25519_sign( signature, sign_data, sign_data_len, bam_fuzz_pack_identity_public_key,
                   bam_fuzz_pack_identity_private_key, bam_fuzz_pack_sha );
}

struct bam_fuzz_pack {
  fd_pack_ctx_t   ctx[1];
  void *          storage;
  fd_rng_t        rng_mem[1];
  fd_rng_t *      rng;
  uchar           execle_busy_fseq_mem[ FD_FSEQ_FOOTPRINT ] __attribute__((aligned(FD_FSEQ_ALIGN)));
  uchar           bam_status_fseq_mem [ FD_FSEQ_FOOTPRINT ] __attribute__((aligned(FD_FSEQ_ALIGN)));
  ulong *         execle_busy_fseq;
  bam_fuzz_link_t leader_in[1];
  ulong           leader_in_chunk;
  ulong           leader_seq;
  bam_fuzz_outs_t outs;

  /* With the tip crank, what initializer bundles left on chain */
  fd_bundle_crank_tip_payment_config_t chain_config[1];
  ulong                                chain_tip_receiver_epoch; /* epoch whose tip receiver exists */
};

static fd_pack_out_ctx_t
bam_fuzz_pack_out( bam_fuzz_pack_t * h,
                   ulong             idx,
                   fd_wksp_t *       wksp,
                   ulong             mtu ) {
  bam_fuzz_link_t const * o = bam_fuzz_outs_add( &h->outs, idx, wksp, BAM_FUZZ_PACK_MCACHE_DEPTH, mtu );
  return (fd_pack_out_ctx_t){ .mem = o->mem, .chunk0 = o->chunk0, .wmark = o->wmark, .chunk = o->chunk0, .out_idx = idx };
}

bam_fuzz_pack_t *
bam_fuzz_pack_new( fd_wksp_t *                 wksp,
                   bam_fuzz_link_t const *     in,
                   bam_fuzz_link_t             out[ BAM_FUZZ_OUT_MAX ],
                   ulong **                    execle_busy_fseq,
                   bam_fuzz_pack_cfg_t const * cfg,
                   fd_bam_fee_cfg_t const *    fee_cfg ) {
  bam_fuzz_pack_t * h = fd_wksp_alloc_laddr( wksp, alignof(bam_fuzz_pack_t), sizeof(bam_fuzz_pack_t), 1UL );
  FD_TEST( h );
  fd_memset( h, 0, sizeof(*h) );
  fd_pack_ctx_t * ctx = h->ctx;

  fd_pack_limits_t upper = {
    .max_cost_per_block           = FD_PACK_MAX_COST_PER_BLOCK_UPPER_BOUND,
    .max_write_cost_per_acct      = FD_PACK_MAX_WRITE_COST_PER_ACCT_UPPER_BOUND,
    .max_data_bytes_per_block     = FD_PACK_MAX_DATA_PER_BLOCK,
    .max_txn_per_microblock       = EFFECTIVE_TXN_PER_MICROBLOCK,
    .max_microblocks_per_block    = (ulong)UINT_MAX,
    .max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK,
    .max_v1_account_locks         = MAX_TX_ACCOUNT_LOCKS,
  };
  fd_pack_limits_t lower = upper;
  lower.max_cost_per_block      = FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND;
  lower.max_write_cost_per_acct = FD_PACK_MAX_WRITE_COST_PER_ACCT_LOWER_BOUND;
  lower.max_v1_account_locks    = MAX_TX_ACCOUNT_LOCKS_V0;

  ulong pack_footprint = fd_pack_footprint( BAM_FUZZ_PACK_PENDING_TXN_MAX, BUNDLE_META_SZ, BAM_FUZZ_PACK_EXECLE_CNT, &upper );
  ulong sig_ele_cnt    = BAM_FUZZ_PACK_PENDING_TXN_MAX*FD_PACK_MAX_TXN_PER_BUNDLE;
  ulong sig_chain_cnt  = pack_tile_bam_sig_map_chain_cnt( BAM_FUZZ_PACK_PENDING_TXN_MAX );
  ulong l = FD_LAYOUT_INIT;
  l = FD_LAYOUT_APPEND( l, fd_pack_align(),                pack_footprint );
  l = FD_LAYOUT_APPEND( l, alignof(pack_bam_work_t),        BAM_FUZZ_PACK_PENDING_TXN_MAX*sizeof(pack_bam_work_t) );
  l = FD_LAYOUT_APPEND( l, alignof(pack_bam_sig_ele_t),     sig_ele_cnt*sizeof(pack_bam_sig_ele_t) );
  l = FD_LAYOUT_APPEND( l, pack_bam_sig_map_align(),        pack_bam_sig_map_footprint( sig_chain_cnt ) );
  ulong footprint = FD_LAYOUT_FINI( l, 4096UL );
  h->storage = fd_wksp_alloc_laddr( wksp, 4096UL, footprint, 1UL );
  FD_TEST( h->storage );

  h->rng = fd_rng_join( fd_rng_new( h->rng_mem, 0U, 3UL ) );
  FD_TEST( h->rng );

  FD_SCRATCH_ALLOC_INIT( alloc, h->storage );
  ctx->pack = fd_pack_join( fd_pack_new( FD_SCRATCH_ALLOC_APPEND( alloc, fd_pack_align(), pack_footprint ),
                                         BAM_FUZZ_PACK_PENDING_TXN_MAX, BUNDLE_META_SZ, BAM_FUZZ_PACK_EXECLE_CNT,
                                         &lower, NULL, 0UL, h->rng ) );
  FD_TEST( ctx->pack );
  ctx->bam_work         = FD_SCRATCH_ALLOC_APPEND( alloc, alignof(pack_bam_work_t), BAM_FUZZ_PACK_PENDING_TXN_MAX*sizeof(pack_bam_work_t) );
  ctx->bam_work_max     = BAM_FUZZ_PACK_PENDING_TXN_MAX;
  ctx->bam_sig_pool     = FD_SCRATCH_ALLOC_APPEND( alloc, alignof(pack_bam_sig_ele_t), sig_ele_cnt*sizeof(pack_bam_sig_ele_t) );
  ctx->bam_sig_map      = pack_bam_sig_map_join( pack_bam_sig_map_new(
                              FD_SCRATCH_ALLOC_APPEND( alloc, pack_bam_sig_map_align(), pack_bam_sig_map_footprint( sig_chain_cnt ) ),
                              sig_chain_cnt, 0UL ) );
  FD_TEST( ctx->bam_sig_map );
  FD_TEST( FD_SCRATCH_ALLOC_FINI( alloc, 4096UL )<=(ulong)h->storage+footprint );

  h->execle_busy_fseq  = fd_fseq_join( fd_fseq_new( h->execle_busy_fseq_mem, ULONG_MAX ) );
  ctx->bam_status_fseq = fd_fseq_join( fd_fseq_new( h->bam_status_fseq_mem, FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE ) );
  FD_TEST( h->execle_busy_fseq && ctx->bam_status_fseq );

  bam_fuzz_link_new( h->leader_in, wksp, 4UL, sizeof(fd_became_leader_t) );
  h->leader_in_chunk = h->leader_in->chunk0;

  ctx->execle_out[ 0 ] = bam_fuzz_pack_out( h, BAM_FUZZ_PACK_OUT_EXECLE,     wksp, MAX_MICROBLOCK_SZ              );
  ctx->poh_out         = bam_fuzz_pack_out( h, BAM_FUZZ_PACK_OUT_MOTOR,      wksp, sizeof(fd_done_packing_t)      );
  ctx->bam_leader_out  = bam_fuzz_pack_out( h, BAM_FUZZ_PACK_OUT_BAM_LEADER, wksp, sizeof(fd_bam_leader_state_t)  );
  ctx->bam_result_out  = bam_fuzz_pack_out( h, BAM_FUZZ_PACK_OUT_BAM_RESULT, wksp, sizeof(fd_bam_bundle_result_t) );
  ctx->bam_stem        = h->outs.stem; /* as before_credit sets it before any frag */

  ctx->in_kind[ BAM_FUZZ_PACK_IN_RESOLV_IDX ] = IN_KIND_RESOLV;
  ctx->in     [ BAM_FUZZ_PACK_IN_RESOLV_IDX ] = (fd_pack_in_ctx_t){ .mem = in->mem, .chunk0 = in->chunk0, .wmark = in->wmark };
  ctx->in_kind[ BAM_FUZZ_PACK_IN_REPLAY_IDX ] = IN_KIND_REPLAY;
  ctx->in     [ BAM_FUZZ_PACK_IN_REPLAY_IDX ] = (fd_pack_in_ctx_t){ .mem = h->leader_in->mem, .chunk0 = h->leader_in->chunk0,
                                                                    .wmark = h->leader_in->wmark };

  /* Fields not set here are zero-initialized.  The auction strategy is
     left out: its auctions run on the host tick counter, so the same
     input would schedule differently from run to run. */
  ctx->strategy                           = cfg->balanced ? FD_PACK_STRATEGY_BALANCED : FD_PACK_STRATEGY_PERF;
  ctx->use_consumed_cus                   = !!cfg->use_consumed_cus;
  ctx->max_pending_transactions           = BAM_FUZZ_PACK_PENDING_TXN_MAX;
  ctx->leader_slot                        = ULONG_MAX;
  ctx->leader_bank_idx                    = ULONG_MAX;
  ctx->leader_bank_seq                    = ULONG_MAX;
  ctx->update_parent_bank->slot           = ULONG_MAX;
  fd_clock_tile_init( ctx->clock );
  ctx->microblock_duration_ticks          = (ulong)(fd_tempo_tick_per_ns( NULL )*(double)MICROBLOCK_DURATION_NS + 0.5);
  ctx->limits.slot_max_cost               = lower.max_cost_per_block;
  ctx->limits.slot_max_write_cost_per_acct = lower.max_write_cost_per_acct;
  ctx->limits.slot_max_v1_account_locks   = lower.max_v1_account_locks;
  ctx->max_cost_per_block                 = upper.max_cost_per_block; /* the config limits that cap the leader's */
  ctx->max_shreds_per_block               = FD_SHRED_BLK_MAX;
  ctx->execle_cnt                         = BAM_FUZZ_PACK_EXECLE_CNT;
  ctx->execle_idle_bitset                 = fd_ulong_mask_lsb( (int)BAM_FUZZ_PACK_EXECLE_CNT );
  ctx->execle_current[ 0 ]                = h->execle_busy_fseq;
  ctx->execle_expect [ 0 ]                = ULONG_MAX;
  for( ulong i=0UL; i<FD_PACK_BAM_RECENT_SLOT_CNT; i++ ) ctx->bam_recent_slot[ i ].slot = ULONG_MAX;
  fd_histf_join( fd_histf_new( ctx->bam_work_rx_to_first_outcome_nanos, FD_MHIST_MIN( PACK, BAM_WORK_RX_TO_FIRST_OUTCOME_NANOS ),
                                                                       FD_MHIST_MAX( PACK, BAM_WORK_RX_TO_FIRST_OUTCOME_NANOS ) ) );
  fd_histf_join( fd_metrics_histf_new_ns( ctx->schedule_duration, FD_MHIST_EDGES_NS( PACK, MICROBLOCK_SCHEDULE_DURATION_NANOS ) ) );
  fd_histf_join( fd_metrics_histf_new_ns( ctx->no_sched_duration, FD_MHIST_EDGES_NS( PACK, MICROBLOCK_SCHEDULE_EMPTY_DURATION_NANOS ) ) );
  fd_histf_join( fd_metrics_histf_new_ns( ctx->insert_duration,   FD_MHIST_EDGES_NS( PACK, TXN_INSERT_DURATION_NANOS ) ) );
  fd_histf_join( fd_metrics_histf_new_ns( ctx->complete_duration, FD_MHIST_EDGES_NS( PACK, MICROBLOCK_COMPLETE_DURATION_NANOS ) ) );
  ctx->metric_state_begin         = fd_tickcount();
  ctx->last_bam_leader_state.slot = ULONG_MAX;
  ctx->bam_fee_cfg                = fee_cfg; /* the builder BAM's config names */

  /* As unprivileged_init sets up the crank.  The keyswitch is left out:
     only during_housekeeping reads it, which the harness does not run. */
  ctx->crank->enabled = !!cfg->crank;
  if( FD_UNLIKELY( cfg->crank ) ) {
    if( FD_UNLIKELY( !bam_fuzz_pack_sha ) ) {
      bam_fuzz_pack_sha = fd_sha512_join( fd_sha512_new( bam_fuzz_pack_sha_mem ) );
      FD_TEST( fd_ed25519_public_from_private( bam_fuzz_pack_identity_public_key, bam_fuzz_pack_identity_private_key, bam_fuzz_pack_sha ) );
    }
    fd_memcpy( ctx->crank->identity_pubkey->b, bam_fuzz_pack_identity_public_key, 32UL );
    fd_memset( ctx->crank->vote_pubkey->b, 0x7e, 32UL );
    fd_acct_addr_t tip_distribution[1], tip_payment[1], merkle_root_authority[1];
    FD_TEST( fd_base58_decode_32( BAM_FUZZ_TIP_DISTRIBUTION_PROGRAM, tip_distribution->b ) );
    FD_TEST( fd_base58_decode_32( BAM_FUZZ_TIP_PAYMENT_PROGRAM,      tip_payment->b      ) );
    fd_memset( merkle_root_authority->b, 0x3a, 32UL );
    FD_TEST( fd_bundle_crank_gen_init( ctx->crank->gen, tip_distribution, tip_payment,
                                       (fd_acct_addr_t const *)ctx->crank->vote_pubkey->b, merkle_root_authority,
                                       schedule_strategy_strings[ ctx->strategy ], BAM_FUZZ_PACK_COMMISSION_BPS ) );
    ctx->crank->prev_config->discriminator       = 0x82ccfa1ee0aa0c9bUL;
    ctx->crank->prev_config->tip_receiver->b[1]  = 1;
    ctx->crank->prev_config->block_builder->b[2] = 1;
    /* The chain starts as unprivileged_init assumes it */
    *h->chain_config            = *ctx->crank->prev_config;
    h->chain_tip_receiver_epoch = ULONG_MAX;
  }

  fd_memcpy( out, h->outs.link, sizeof(h->outs.link) );
  *execle_busy_fseq = h->execle_busy_fseq;
  return h;
}

void
bam_fuzz_pack_delete( bam_fuzz_pack_t * h ) {
  FD_TEST( fd_pack_delete( fd_pack_leave( h->ctx->pack ) ) );
  FD_TEST( fd_rng_delete( fd_rng_leave( h->rng ) )==h->rng_mem );
  FD_TEST( fd_fseq_delete( fd_fseq_leave( h->execle_busy_fseq     ) )==h->execle_busy_fseq_mem );
  FD_TEST( fd_fseq_delete( fd_fseq_leave( h->ctx->bam_status_fseq ) )==h->bam_status_fseq_mem  );
  bam_fuzz_link_delete( h->leader_in );
  bam_fuzz_outs_delete( &h->outs );
  fd_wksp_free_laddr( h->storage );
  fd_wksp_free_laddr( h );
}

/* bam_fuzz_pack_after_credit runs pack's after_credit, which alone
   schedules.  Every transaction here comes from BAM and pack's BAM
   ownership is fixed active, so nothing may leave for execle, not even
   the tip crank, while the slot's parent is unconfirmed. */

static void
bam_fuzz_pack_after_credit( bam_fuzz_pack_t * h ) {
  int   unconfirmed = bam_fuzz_pack_parent_unconfirmed( h );
  ulong execle_seq  = h->outs.seqs[ BAM_FUZZ_PACK_OUT_EXECLE ];
  int   opt_poll_in = 1;
  int   charge_busy = 0;
  after_credit( h->ctx, h->outs.stem, &opt_poll_in, &charge_busy );
  FD_TEST( !unconfirmed || h->outs.seqs[ BAM_FUZZ_PACK_OUT_EXECLE ]==execle_seq );
}

/* bam_fuzz_pack_replay_frag delivers the sz byte message written at
   leader_in_chunk to pack, as replay's sig. */

static void
bam_fuzz_pack_replay_frag( bam_fuzz_pack_t * h,
                           ulong             sig,
                           ulong             sz ) {
  FD_TEST( !before_frag( h->ctx, BAM_FUZZ_PACK_IN_REPLAY_IDX, h->leader_seq, sig ) );
  during_frag( h->ctx, BAM_FUZZ_PACK_IN_REPLAY_IDX, h->leader_seq, sig, h->leader_in_chunk, sz, 0UL );
  after_frag( h->ctx, BAM_FUZZ_PACK_IN_REPLAY_IDX, h->leader_seq, sig, sz, 0UL, 0UL, h->outs.stem );
  h->leader_seq++;
  h->leader_in_chunk = fd_dcache_compact_next( h->leader_in_chunk, sz, h->leader_in->chunk0, h->leader_in->wmark );
}

/* bam_fuzz_pack_replay_bank gives pack the leader bank for leader->slot,
   as REPLAY_SIG_BECAME_LEADER or REPLAY_SIG_UPDATE_PARENT_BANK. */

static void
bam_fuzz_pack_replay_bank( bam_fuzz_pack_t *             h,
                           ulong                         sig,
                           fd_bam_leader_state_t const * leader,
                           void const *                  bank,
                           ulong                         bank_idx,
                           int                           parent_unconfirmed,
                           long                          now_ns ) {
  ulong slot = leader->slot;

  /* Pack enters the slot leader->tick ticks after it began. */
  ulong tick = fd_ulong_min( (ulong)leader->tick, BAM_FUZZ_PACK_TICKS_PER_SLOT );
  FD_TEST( leader->slot_end_ns>now_ns );
  FD_TEST( leader->slot_cu_budget_remaining>=FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND &&
           leader->slot_cu_budget_remaining<=FD_PACK_MAX_COST_PER_BLOCK_UPPER_BOUND );

  fd_became_leader_t * became = fd_chunk_to_laddr( h->leader_in->mem, h->leader_in_chunk );
  fd_memset( became, 0, sizeof(fd_became_leader_t) );
  became->slot                      = slot;
  became->parent_unconfirmed        = parent_unconfirmed;
  became->block_height              = bank ? ((fd_bank_t const *)bank)->f.block_height : slot;
  became->slot_start_ns             = now_ns - (long)( tick*BAM_FUZZ_PACK_TICK_NS );
  became->slot_end_ns               = leader->slot_end_ns;
  became->bank_idx                  = bank_idx;
  became->bank_seq                  = bank ? ((fd_bank_t const *)bank)->bank_seq : slot+1UL; /* as replay, unique per bank */
  became->max_microblocks_in_slot   = 64UL;
  became->ticks_per_slot            = BAM_FUZZ_PACK_TICKS_PER_SLOT;
  became->tick_duration_ns          = BAM_FUZZ_PACK_TICK_NS;
  became->limits.slot_max_cost      = leader->slot_cu_budget_remaining;
  became->limits.slot_max_write_cost_per_acct      = FD_PACK_MAX_WRITE_COST_PER_ACCT_LOWER_BOUND;
  became->limits.slot_max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK;
  became->limits.slot_max_data_shreds              = FD_SLOT_PARAMS_400MS.max_shred_idx;
  became->limits.slot_max_v1_account_locks         = MAX_TX_ACCOUNT_LOCKS_V0;
  if( FD_UNLIKELY( h->ctx->crank->enabled ) ) {
    /* As replay reads them from the leader bank */
    fd_bank_t const * b = (fd_bank_t const *)bank;
    FD_TEST( b );
    became->epoch             = fd_slot_to_epoch( &b->f.epoch_schedule, slot, NULL );
    became->bundle->config[0] = h->chain_config[0];
    fd_memcpy( became->bundle->last_blockhash, b->f.poh.hash, 32UL );
    if( became->epoch==h->chain_tip_receiver_epoch ) {
      FD_TEST( fd_base58_decode_32( BAM_FUZZ_TIP_DISTRIBUTION_PROGRAM, became->bundle->tip_receiver_owner ) );
    }
  }

  bam_fuzz_pack_replay_frag( h, sig, sizeof(fd_became_leader_t) );
}

bam_fuzz_res_t
bam_fuzz_pack_set_leader_slot( bam_fuzz_pack_t *             h,
                               fd_bam_leader_state_t const * leader,
                               void const *                  bank,
                               ulong                         bank_idx,
                               int                           parent_unconfirmed,
                               long                          now_ns ) {
  bam_fuzz_res_t res = bam_fuzz_outs_begin( &h->outs );
  bam_fuzz_pack_now_ns = now_ns;
  ulong slot = leader->slot;

  /* Replay sends became leader only after Pack ended the previous
     leader slot, so a new slot ends the current one first. */
  if( FD_UNLIKELY( slot==ULONG_MAX || ( h->ctx->leader_slot!=ULONG_MAX && h->ctx->leader_slot!=slot ) ) ) {
    if( FD_UNLIKELY( bam_fuzz_pack_parent_unconfirmed( h ) ) ) {
      /* Pack holds the slot's end until replay resolves its parent */
      fd_clock_tile_set( h->ctx->clock, now_ns );
      fd_replay_abandon_leader_t * abandon = fd_chunk_to_laddr( h->leader_in->mem, h->leader_in_chunk );
      abandon->slot = h->ctx->leader_slot;
      bam_fuzz_pack_replay_frag( h, REPLAY_SIG_ABANDON_LEADER, sizeof(fd_replay_abandon_leader_t) );
      FD_TEST( h->ctx->leader_slot==ULONG_MAX );
    }
    if( FD_LIKELY( h->ctx->leader_slot!=ULONG_MAX ) ) {
      /* after_credit returns before the slot-end check while skip_cnt>0
         (set after every scheduled microblock).  Production Pack keeps
         iterating on a monotonic clock and ends the slot within
         skip_cnt+1 callbacks; a single call here can leave Pack leader,
         and later pumps rewind the clock below slot_end_ns, so Pack would
         schedule into the execle bank the harness already tore down. */
      bam_fuzz_pack_now_ns = h->ctx->slot_end_ns;
      fd_clock_tile_set( h->ctx->clock, h->ctx->slot_end_ns );
      ulong max_iter = (ulong)fd_long_max( h->ctx->skip_cnt, 0L ) + 1UL;
      /* skip_cnt is one microblock's schedule_cnt, or execle_cnt+1
         with use_consumed_cus, so a larger value means runaway state. */
      FD_TEST( max_iter<=MAX_TXN_PER_MICROBLOCK+1UL );
      for( ulong i=0UL; i<max_iter && h->ctx->leader_slot!=ULONG_MAX; i++ ) bam_fuzz_pack_after_credit( h );
      FD_TEST( h->ctx->leader_slot==ULONG_MAX );
    }
    if( FD_LIKELY( slot==ULONG_MAX ) ) return bam_fuzz_outs_end( &h->outs, res );
    bam_fuzz_pack_now_ns = now_ns;
  }

  fd_clock_tile_set( h->ctx->clock, now_ns );
  if( FD_LIKELY( h->ctx->leader_slot==slot ) ) return bam_fuzz_outs_end( &h->outs, res );

  bam_fuzz_pack_replay_bank( h, REPLAY_SIG_BECAME_LEADER, leader, bank, bank_idx, parent_unconfirmed, now_ns );
  /* Without the tip crank, model an initializer found in good shape. */
  if( !h->ctx->crank->enabled ) fd_pack_set_initializer_bundles_ready( h->ctx->pack );
  return bam_fuzz_outs_end( &h->outs, res );
}

int
bam_fuzz_pack_parent_unconfirmed( bam_fuzz_pack_t const * h ) {
  return h->ctx->leader_slot!=ULONG_MAX && h->ctx->slot_parent_unconfirmed;
}

bam_fuzz_res_t
bam_fuzz_pack_resolve_parent( bam_fuzz_pack_t *             h,
                              int                           how,
                              int                           late,
                              fd_bam_leader_state_t const * leader,
                              void const *                  bank,
                              ulong                         bank_idx,
                              long                          now_ns ) {
  bam_fuzz_res_t  res  = bam_fuzz_outs_begin( &h->outs );
  fd_pack_ctx_t * ctx  = h->ctx;
  ulong           slot = ctx->leader_slot;
  FD_TEST( bam_fuzz_pack_parent_unconfirmed( h ) );

  if( FD_UNLIKELY( late ) ) {
    bam_fuzz_pack_now_ns = ctx->slot_end_ns;
    fd_clock_tile_set( ctx->clock, ctx->slot_end_ns );
    bam_fuzz_pack_after_credit( h );
    FD_TEST( ctx->slot_end_held );
  }
  bam_fuzz_pack_now_ns = now_ns;
  fd_clock_tile_set( ctx->clock, now_ns );

  void * msg = fd_chunk_to_laddr( h->leader_in->mem, h->leader_in_chunk );
  if( FD_LIKELY( how==BAM_FUZZ_PARENT_CONFIRM ) ) {
    *(fd_replay_confirm_parent_t *)msg = (fd_replay_confirm_parent_t){ .slot = slot };
    bam_fuzz_pack_replay_frag( h, REPLAY_SIG_CONFIRM_PARENT, sizeof(fd_replay_confirm_parent_t) );
  }
  if( FD_UNLIKELY( how==BAM_FUZZ_PARENT_SWITCH || how==BAM_FUZZ_PARENT_SWITCH_ABANDON ) ) {
    *(fd_replay_update_parent_t *)msg = (fd_replay_update_parent_t){ .slot = slot, .parent_slot = slot-2UL, .slot_end_ns = leader->slot_end_ns };
    bam_fuzz_pack_replay_frag( h, REPLAY_SIG_UPDATE_PARENT, sizeof(fd_replay_update_parent_t) );
    msg = fd_chunk_to_laddr( h->leader_in->mem, h->leader_in_chunk );
  }
  if( FD_UNLIKELY( how==BAM_FUZZ_PARENT_SWITCH ) ) {
    bam_fuzz_pack_replay_bank( h, REPLAY_SIG_UPDATE_PARENT_BANK, leader, bank, bank_idx, 0, now_ns );
  }
  if( FD_UNLIKELY( how==BAM_FUZZ_PARENT_ABANDON || how==BAM_FUZZ_PARENT_SWITCH_ABANDON ) ) {
    *(fd_replay_abandon_leader_t *)msg = (fd_replay_abandon_leader_t){ .slot = slot };
    bam_fuzz_pack_replay_frag( h, REPLAY_SIG_ABANDON_LEADER, sizeof(fd_replay_abandon_leader_t) );
  }

  /* One call sends the UpdateParent, the next one resumes or ends the
     slot */
  for( ulong i=0UL; i<2UL && ctx->parent_switch!=FD_PACK_PARENT_SWITCH_NONE; i++ ) bam_fuzz_pack_after_credit( h );
  FD_TEST( ctx->parent_switch==FD_PACK_PARENT_SWITCH_NONE );
  FD_TEST( !ctx->slot_parent_unconfirmed && !ctx->slot_end_held );

  int goes_on = how==BAM_FUZZ_PARENT_SWITCH || ( how==BAM_FUZZ_PARENT_CONFIRM && !late );
  FD_TEST( ctx->leader_slot==( goes_on ? slot : ULONG_MAX ) );
  if( FD_LIKELY( goes_on && !ctx->crank->enabled ) ) fd_pack_set_initializer_bundles_ready( ctx->pack );
  return bam_fuzz_outs_end( &h->outs, res );
}

void
bam_fuzz_pack_crank_landed( bam_fuzz_pack_t * h ) {
  FD_TEST( h->ctx->crank->enabled );
  *h->chain_config            = *h->ctx->crank->prev_config;
  h->chain_tip_receiver_epoch = h->ctx->crank->epoch;
}

void
bam_fuzz_pack_join_rebates( bam_fuzz_pack_t *       h,
                            bam_fuzz_link_t const * in ) {
  FD_TEST( h->ctx->use_consumed_cus );
  h->ctx->in_kind[ BAM_FUZZ_PACK_IN_EXECLE_IDX ] = IN_KIND_EXECLE;
  h->ctx->in     [ BAM_FUZZ_PACK_IN_EXECLE_IDX ] = (fd_pack_in_ctx_t){ .mem = in->mem, .chunk0 = in->chunk0, .wmark = in->wmark };
}

bam_fuzz_res_t
bam_fuzz_pack_rebate_frag( bam_fuzz_pack_t *      h,
                           fd_frag_meta_t const * meta,
                           ulong                  seq,
                           long                   now_ns ) {
  bam_fuzz_res_t res = bam_fuzz_outs_begin( &h->outs );
  bam_fuzz_pack_now_ns = now_ns;
  fd_clock_tile_set( h->ctx->clock, now_ns );
  during_frag( h->ctx, BAM_FUZZ_PACK_IN_EXECLE_IDX, seq, meta->sig, meta->chunk, meta->sz, meta->ctl );
  after_frag( h->ctx, BAM_FUZZ_PACK_IN_EXECLE_IDX, seq, meta->sig, meta->sz, meta->tsorig, meta->tspub, h->outs.stem );
  return bam_fuzz_outs_end( &h->outs, res );
}

bam_fuzz_res_t
bam_fuzz_pack_frag( bam_fuzz_pack_t *      h,
                    fd_frag_meta_t const * meta,
                    ulong                  seq,
                    long                   now_ns ) {
  bam_fuzz_res_t res = bam_fuzz_outs_begin( &h->outs );
  bam_fuzz_pack_now_ns = now_ns;
  fd_clock_tile_set( h->ctx->clock, now_ns );
  during_frag( h->ctx, BAM_FUZZ_PACK_IN_RESOLV_IDX, seq, meta->sig, meta->chunk, meta->sz, meta->ctl );
  after_frag( h->ctx, BAM_FUZZ_PACK_IN_RESOLV_IDX, seq, meta->sig, meta->sz, meta->tsorig, meta->tspub, h->outs.stem );
  return bam_fuzz_outs_end( &h->outs, res );
}

bam_fuzz_res_t
bam_fuzz_pack_credit( bam_fuzz_pack_t * h,
                      long              now_ns ) {
  bam_fuzz_res_t res = bam_fuzz_outs_begin( &h->outs );
  /* Keep Pack on the harness timeline even after an expensive result-queue
     check; elapsed host time must not close a simulated leader slot. */
  bam_fuzz_pack_now_ns = now_ns;
  fd_clock_tile_set( h->ctx->clock, now_ns );
  int charge_busy = 0;
  before_credit( h->ctx, h->outs.stem, &charge_busy );
  bam_fuzz_pack_after_credit( h );
  return bam_fuzz_outs_end( &h->outs, res );
}
