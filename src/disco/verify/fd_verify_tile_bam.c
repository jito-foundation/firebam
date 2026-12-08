/* FireBAM part of the verify tile, included once by fd_verify_tile.c.
   BAM txns arrive parsed and skip the HA dedup tcache (BAM may resend a
   txn that did not land).  Verify tiles take bam_verif frags round
   robin, so the members of a batch can land on different tiles.  Each
   frag is checked on its own and always published to dedup 0, with its
   bam_verif seq plus one as sig: dedup puts BAM frags back in bam_verif
   order and fails the members after a failed one.  A failed txn is
   published for pack with its parsed txn zeroed, so no consumer of the
   verified stream can act on an unverified txn. */

static fd_txn_m_t *
batch_flush( fd_verify_ctx_t *   ctx,
             fd_stem_context_t * stem,
             ulong               staged_sz );

/* BAM frags arrive parsed, so they can exceed FD_TPU_RAW_MTU.
   during_frag already picked out 0. */
static inline void
fd_verify_tile_bam_during_frag( fd_verify_ctx_t * ctx,
                                ulong             in_idx,
                                ulong             chunk,
                                ulong             sz ) {
  if( FD_UNLIKELY( chunk<ctx->in[in_idx].chunk0 || chunk>ctx->in[in_idx].wmark || sz>FD_TPU_PARSED_MTU ) )
    FD_LOG_ERR(( "chunk %lu %lu corrupt, not in range [%lu,%lu,%lu]", chunk, sz, ctx->in[in_idx].chunk0, ctx->in[in_idx].wmark, FD_TPU_PARSED_MTU ));
  fd_memcpy( fd_chunk_to_laddr( ctx->out_mem, ctx->out[ ctx->cur_out ].chunk ), fd_chunk_to_laddr( ctx->in[in_idx].mem, chunk ), sz );
}

/* The queued txns are published first: a later flush compacts them
   from the out chunk and would overwrite a BAM frag published past
   them.  The emptied batch staging then holds this txn's signatures. */
static void
fd_verify_tile_bam_after_frag( fd_verify_ctx_t *   ctx,
                               ulong               seq,
                               ulong               sz,
                               ulong               tsorig,
                               fd_stem_context_t * stem ) {
  fd_txn_m_t * txnm = batch_flush( ctx, stem, sz );
  if( FD_UNLIKELY( txnm->payload_sz>FD_TPU_MTU ) ) FD_LOG_ERR(( "verify: txn payload size %hu exceeds max %lu", txnm->payload_sz, FD_TPU_MTU ));
  fd_txn_t * txnt = fd_txn_m_txn_t( txnm );
  txnm->bam.preprocess_failed = 0U;

  ulong result_idx = FD_METRICS_ENUM_VERIFY_RESULT_V_PARSE_FAILED_IDX;
  if( FD_LIKELY( txnm->txn_t_sz ) ) {
    uchar const * payload = fd_txn_m_payload( txnm );
    ulong         msg_sz  = fd_txn_msg_sz( txnt, (ulong)txnm->payload_sz );
    ulong         sig_cnt = txnt->signature_cnt;
    for( ulong j=0UL; j<sig_cnt; j++ ) {
      ctx->batch_msg   [ j ] = payload + txnt->message_off;
      ctx->batch_msg_sz[ j ] = msg_sz;
      ctx->batch_sig   [ j ] = payload + txnt->signature_off + 64UL*j;
      ctx->batch_pubkey[ j ] = payload + txnt->acct_addr_off + 32UL*j;
    }
    fd_ed25519_verifier_verify_sigs( ctx->verifier, ctx->batch_msg, ctx->batch_msg_sz, ctx->batch_sig, ctx->batch_pubkey,
                                     ctx->batch_result, sig_cnt );
    int ok = 1;
    for( ulong j=0UL; j<sig_cnt; j++ ) ok &= (ctx->batch_result[ j ]==FD_ED25519_SUCCESS);
    result_idx = fd_ulong_if( ok,
                              FD_METRICS_ENUM_VERIFY_RESULT_V_SUCCESS_IDX,
                              FD_METRICS_ENUM_VERIFY_RESULT_V_SIGNATURE_FAILED_IDX );
  }
  ctx->metrics.verify_tile_result[ result_idx ]++;

  if( FD_UNLIKELY( result_idx!=FD_METRICS_ENUM_VERIFY_RESULT_V_SUCCESS_IDX ) ) {
    txnm->bam.preprocess_failed = 1U;
    txnm->txn_t_sz = (ushort)fd_txn_footprint( 0UL, 0UL );
    fd_memset( txnt, 0, txnm->txn_t_sz );
  }

  fd_verify_out_ctx_t * out = ctx->out + ctx->cur_out;
  ulong realized_sz = fd_txn_m_realized_footprint( txnm, 1, 0 );
  fd_stem_publish( stem, ctx->cur_out, seq+1UL, out->chunk, realized_sz, 0UL, tsorig, (ulong)fd_frag_meta_ts_comp( fd_tickcount() ) );
  out->chunk = fd_dcache_compact_next( out->chunk, realized_sz, out->chunk0, out->wmark );
}
