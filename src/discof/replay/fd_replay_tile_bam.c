/* FireBAM part of the replay tile: leader start and metrics. */

#include "../../disco/bam/fd_bam_types.h"

/* While BAM is active, replay skips optimistic leader starts (fast
   leader handover) and leads from ParentReady.  Pack holds BAM work
   until then, so an early start would only shorten BAM's first slot. */

static inline int
replay_bam_active( fd_replay_tile_t const * ctx ) {
  return ctx->bam_status_fseq && fd_fseq_query( ctx->bam_status_fseq )==FD_BAM_STATUS_FSEQ_OVERRIDE_ACTIVE;
}

/* Report the adjusted duration of the slot replay last refreshed its
   epoch info from, which Alpenglow ticks use. */

static inline void
replay_bam_metrics_write( fd_replay_tile_t const * ctx ) {
  FD_MGAUGE_SET( REPLAY, SLOT_DURATION_NANOS, fd_ulong_sat_sub( ctx->ns_per_slot, FD_TARGET_SLOT_ADJUSTMENT_NS ) );
}

static void
replay_bam_init( fd_replay_tile_t * ctx,
                 fd_topo_t const *  topo ) {
  ulong obj_id = fd_pod_query_ulong( topo->props, "bam_status", ULONG_MAX );
  ctx->bam_status_fseq = obj_id==ULONG_MAX ? NULL : fd_fseq_join( fd_topo_obj_laddr( topo, obj_id ) );
  FD_TEST( obj_id==ULONG_MAX || ctx->bam_status_fseq );
}
