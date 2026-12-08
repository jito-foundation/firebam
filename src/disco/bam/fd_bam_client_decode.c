/* protobuf decoding for the BAM client. */

#include "fd_bam_tile_private.h"
#include "fd_bam_vote.h"
#include "fd_bam_grpc.h"
#include "../../ballet/base58/fd_base58.h"
#include "../../ballet/txn/fd_txn.h"
#include "../../flamenco/runtime/fd_system_ids.h"
#include "../../waltz/h2/fd_h2_rbuf.h"

#include <stdarg.h>
#include <stdio.h>

#define FD_BAM_DUMP_ADDR_BUF_SZ                (FD_BASE58_ENCODED_32_SZ + 32UL)
#define FD_BAM_DUMP_PROGRAM_BUF_SZ             (FD_BAM_DUMP_ADDR_BUF_SZ + 32UL)
#define FD_BAM_DUMP_LOG_BUF_SZ                 (31UL*4096UL)
#define FD_BAM_DUMP_HEX_PREVIEW_MAX            24UL
#define FD_BAM_DUMP_IX_ACCT_PREVIEW_MAX        4UL
#define FD_BAM_DUMP_LUT_IDX_PREVIEW_MAX        8UL

static FD_TL char fd_bam_dump_log_buf[ FD_BAM_DUMP_LOG_BUF_SZ ];

static ulong
fd_bam_dump_appendf( char *       buf,
                     ulong        buf_sz,
                     ulong        off,
                     char const * fmt,
                     ... ) {
  if( FD_UNLIKELY( off>=buf_sz ) ) return buf_sz;

  va_list ap;
  va_start( ap, fmt );
  int written = vsnprintf( buf + off, (size_t)( buf_sz - off ), fmt, ap );
  va_end( ap );
  if( FD_UNLIKELY( written<0 ) ) return off;

  ulong written_ulong = (ulong)written;
  if( FD_UNLIKELY( written_ulong >= ( buf_sz - off ) ) ) return buf_sz - 1UL;
  return off + written_ulong;
}

static ulong
fd_bam_dump_append_hex_preview( char *        buf,
                                ulong         buf_sz,
                                ulong         off,
                                uchar const * data,
                                ulong         data_sz,
                                ulong         data_max ) {
  ulong shown = fd_ulong_min( data_sz, data_max );
  for( ulong i=0UL; i<shown; i++ ) {
    off = fd_bam_dump_appendf( buf, buf_sz, off, "%s%02x", i ? " " : "", (uint)data[ i ] );
  }
  if( FD_UNLIKELY( shown < data_sz ) ) off = fd_bam_dump_appendf( buf, buf_sz, off, " ... +%luB", data_sz-shown );
  return off;
}

static ulong
fd_bam_dump_append_idx_preview( char *        buf,
                                ulong         buf_sz,
                                ulong         off,
                                uchar const * idx,
                                ulong         idx_cnt,
                                ulong         idx_max ) {
  ulong shown = fd_ulong_min( idx_cnt, idx_max );
  off = fd_bam_dump_appendf( buf, buf_sz, off, "[" );
  for( ulong i=0UL; i<shown; i++ ) {
    off = fd_bam_dump_appendf( buf, buf_sz, off, "%s%u", i ? ", " : "", (uint)idx[ i ] );
  }
  if( FD_UNLIKELY( shown < idx_cnt ) ) off = fd_bam_dump_appendf( buf, buf_sz, off, ", ... +%lu", idx_cnt-shown );
  return fd_bam_dump_appendf( buf, buf_sz, off, "]" );
}

static ulong
fd_bam_dump_append_inbound_txn( char *                   msg,
                                ulong                    msg_sz,
                                ulong                    off,
                                uchar                    batch_idx,
                                uchar                    batch_cnt,
                                fd_bam_packet_view_t const * packet ) {
  uchar const * payload = packet->payload;
  uint          txn_ord = (uint)batch_idx + 1U;

  uchar txn_buf[ FD_TXN_MAX_SZ ];
  if( FD_UNLIKELY( !fd_txn_parse( payload, packet->payload_sz, txn_buf, NULL ) ) ) {
    off = fd_bam_dump_appendf( msg, msg_sz, off,
                               "  txn[%u/%u]: batch_idx=%u payload_sz=%u parse=failed\n",
                               txn_ord, (uint)batch_cnt,
                               (uint)batch_idx,
                               (uint)packet->payload_sz );
    off = fd_bam_dump_appendf( msg, msg_sz, off, "    bytes: " );
    off = fd_bam_dump_append_hex_preview( msg, msg_sz, off,
                                          payload, packet->payload_sz, FD_BAM_DUMP_HEX_PREVIEW_MAX );
    return fd_bam_dump_appendf( msg, msg_sz, off, "\n" );
  }

  fd_txn_t const * txn  = (fd_txn_t const *)txn_buf;
  fd_ed25519_sig_t const * sigs = fd_txn_get_signatures( txn, payload );
  fd_acct_addr_t const *  keys = fd_txn_get_acct_addrs( txn, payload );
  ulong signer_cnt   = fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_SIGNER   );
  ulong writable_cnt = fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_WRITABLE );
  ulong readonly_cnt = fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_READONLY );

  char fee_payer[ FD_BASE58_ENCODED_32_SZ ] = "<none>";
  if( FD_LIKELY( txn->acct_addr_cnt ) ) fd_base58_encode_32( keys[ 0 ].b, NULL, fee_payer );

  char recent_blockhash[ FD_BASE58_ENCODED_32_SZ ];
  fd_base58_encode_32( fd_txn_get_recent_blockhash( txn, payload ), NULL, recent_blockhash );

  char primary_sig[ FD_BASE58_ENCODED_64_SZ ] = "<none>";
  if( FD_LIKELY( txn->signature_cnt ) ) fd_base58_encode_64( sigs[ 0 ], NULL, primary_sig );

  off = fd_bam_dump_appendf( msg, msg_sz, off,
                             "  txn[%u/%u]: batch_idx=%u payload_sz=%u version=%s sig=%s fee_payer=%s recent_blockhash=%s instructions=%u accounts=%lu (static=%u loaded=%u signers=%lu writable=%lu readonly=%lu luts=%u)%s\n",
                             txn_ord, (uint)batch_cnt,
                             (uint)batch_idx,
                             (uint)packet->payload_sz,
                             txn->transaction_version==FD_TXN_V1 ? "v1" :
                             txn->transaction_version==FD_TXN_V0 ? "v0" : "legacy",
                             primary_sig,
                             fee_payer,
                             recent_blockhash,
                             (uint)txn->instr_cnt,
                             (ulong)txn->acct_addr_cnt + (ulong)txn->addr_table_adtl_cnt,
                             (uint)txn->acct_addr_cnt,
                             (uint)txn->addr_table_adtl_cnt,
                             signer_cnt,
                             writable_cnt,
                             readonly_cnt,
                             (uint)txn->addr_table_lookup_cnt,
                             fd_bam_txn_is_simple_vote( txn, payload ) ? " simple_vote=1" : "" );

  off = fd_bam_dump_appendf( msg, msg_sz, off, "    signatures:" );
  for( ulong i=0UL; i<txn->signature_cnt; i++ ) {
    char sig_b58[ FD_BASE58_ENCODED_64_SZ ];
    fd_base58_encode_64( sigs[ i ], NULL, sig_b58 );
    off = fd_bam_dump_appendf( msg, msg_sz, off, " [%lu]=%s", i, sig_b58 );
  }
  if( FD_UNLIKELY( !txn->signature_cnt ) ) off = fd_bam_dump_appendf( msg, msg_sz, off, " none" );
  off = fd_bam_dump_appendf( msg, msg_sz, off, "\n" );

  if( txn->transaction_version==FD_TXN_V0 && txn->addr_table_lookup_cnt ) {
    fd_txn_acct_addr_lut_t const * luts = fd_txn_get_address_tables_const( txn );
    for( ulong i=0UL; i<txn->addr_table_lookup_cnt; i++ ) {
      fd_acct_addr_t const * addr = (fd_acct_addr_t const *)( (ulong)payload + (ulong)luts[i].addr_off );
      char addr_b58[ FD_BASE58_ENCODED_32_SZ ];
      fd_base58_encode_32( addr->b, NULL, addr_b58 );
      uchar const * w_idx = (uchar const *)( (ulong)payload + (ulong)luts[i].writable_off );
      uchar const * r_idx = (uchar const *)( (ulong)payload + (ulong)luts[i].readonly_off );
      off = fd_bam_dump_appendf( msg, msg_sz, off,
                                 "    lut[%lu]: table=%s writable=",
                                 i,
                                 addr_b58 );
      off = fd_bam_dump_append_idx_preview( msg, msg_sz, off,
                                            w_idx, (ulong)luts[ i ].writable_cnt, FD_BAM_DUMP_LUT_IDX_PREVIEW_MAX );
      off = fd_bam_dump_appendf( msg, msg_sz, off, " readonly=" );
      off = fd_bam_dump_append_idx_preview( msg, msg_sz, off,
                                            r_idx, (ulong)luts[ i ].readonly_cnt, FD_BAM_DUMP_LUT_IDX_PREVIEW_MAX );
      off = fd_bam_dump_appendf( msg, msg_sz, off, "\n" );
    }
  }

  for( ulong ix_idx=0UL; ix_idx<(ulong)txn->instr_cnt; ix_idx++ ) {
    fd_txn_instr_t const * instr = &txn->instr[ ix_idx ];
    uchar const * acct_idx = fd_txn_get_instr_accts( instr, payload );
    ulong ix_signer_cnt   = 0UL;
    ulong ix_writable_cnt = 0UL;
    ulong ix_lookup_cnt   = 0UL;
    for( ulong j=0UL; j<instr->acct_cnt; j++ ) {
      uchar acct = acct_idx[ j ];
      ix_signer_cnt   += (ulong)!!fd_txn_is_signer  ( txn, (int)acct );
      ix_writable_cnt += (ulong)!!fd_txn_is_writable( txn,        acct );
      ix_lookup_cnt   += (ulong)( acct >= txn->acct_addr_cnt );
    }

    char prog_descr[ FD_BAM_DUMP_PROGRAM_BUF_SZ ];
    if( FD_LIKELY( instr->program_id < txn->acct_addr_cnt ) ) {
      fd_base58_encode_32( keys[ instr->program_id ].b, NULL, prog_descr );
      fd_pubkey_t const * progkey = (fd_pubkey_t const *)&keys[ instr->program_id ];
      char const * label = NULL;
      if     ( fd_pubkey_eq( progkey, &fd_solana_system_program_id                 ) ) label = "system";
      else if( fd_pubkey_eq( progkey, &fd_solana_vote_program_id                   ) ) label = "vote";
      else if( fd_pubkey_eq( progkey, &fd_solana_stake_program_id                  ) ) label = "stake";
      else if( fd_pubkey_eq( progkey, &fd_solana_config_program_id                 ) ) label = "config";
      else if( fd_pubkey_eq( progkey, &fd_solana_bpf_loader_deprecated_program_id  ) ) label = "bpf_loader_deprecated";
      else if( fd_pubkey_eq( progkey, &fd_solana_bpf_loader_program_id             ) ) label = "bpf_loader";
      else if( fd_pubkey_eq( progkey, &fd_solana_bpf_loader_upgradeable_program_id ) ) label = "bpf_loader_upgradeable";
      else if( fd_pubkey_eq( progkey, &fd_solana_bpf_loader_v4_program_id          ) ) label = "bpf_loader_v4";
      else if( fd_pubkey_eq( progkey, &fd_solana_compute_budget_program_id         ) ) label = "compute_budget";
      else if( fd_pubkey_eq( progkey, &fd_solana_address_lookup_table_program_id   ) ) label = "address_lookup_table";
      else if( fd_pubkey_eq( progkey, &fd_solana_spl_token_id                      ) ) label = "spl_token";
      else if( fd_pubkey_eq( progkey, &fd_solana_ed25519_sig_verify_program_id     ) ) label = "ed25519_sigverify";
      else if( fd_pubkey_eq( progkey, &fd_solana_keccak_secp_256k_program_id       ) ) label = "keccak_secp256k1";
      else if( fd_pubkey_eq( progkey, &fd_solana_secp256r1_program_id              ) ) label = "secp256r1";
      if( FD_LIKELY( label ) ) fd_bam_dump_appendf( prog_descr, FD_BAM_DUMP_PROGRAM_BUF_SZ, strlen( prog_descr ), " [%s]", label );
    } else {
      snprintf( prog_descr, FD_BAM_DUMP_PROGRAM_BUF_SZ, "<lookup acct[%u]>", (uint)instr->program_id );
    }
    off = fd_bam_dump_appendf( msg, msg_sz, off,
                               "    ix[%lu]: program_id_index=%u program=%s acct_cnt=%u signer_cnt=%lu writable_cnt=%lu lookup_cnt=%lu data_sz=%u",
                               ix_idx,
                               (uint)instr->program_id,
                               prog_descr,
                               (uint)instr->acct_cnt,
                               ix_signer_cnt,
                               ix_writable_cnt,
                               ix_lookup_cnt,
                               (uint)instr->data_sz );

    uchar const * data = fd_txn_get_instr_data( instr, payload );
    if( FD_LIKELY( instr->data_sz ) ) {
      off = fd_bam_dump_appendf( msg, msg_sz, off, " data=" );
      off = fd_bam_dump_append_hex_preview( msg, msg_sz, off,
                                            data, (ulong)instr->data_sz, FD_BAM_DUMP_HEX_PREVIEW_MAX );
    }
    off = fd_bam_dump_appendf( msg, msg_sz, off, "\n" );

    if( FD_LIKELY( instr->acct_cnt ) ) {
      ulong shown = fd_ulong_min( (ulong)instr->acct_cnt, FD_BAM_DUMP_IX_ACCT_PREVIEW_MAX );
      off = fd_bam_dump_appendf( msg, msg_sz, off, "    accts: [" );
      for( ulong j=0UL; j<shown; j++ ) {
        uchar acct = acct_idx[ j ];
        char acct_descr[ FD_BAM_DUMP_ADDR_BUF_SZ ];
        if( FD_LIKELY( acct < txn->acct_addr_cnt ) ) fd_base58_encode_32( keys[ acct ].b, NULL, acct_descr );
        else                                         snprintf( acct_descr, FD_BAM_DUMP_ADDR_BUF_SZ, "<lookup acct[%u]>", (uint)acct );

        char acct_flags[ 4 ];
        acct_flags[ 0 ] = fd_txn_is_signer  ( txn, (int)acct ) ? 's' : '-';
        acct_flags[ 1 ] = fd_txn_is_writable( txn,        acct ) ? 'w' : 'r';
        acct_flags[ 2 ] = acct < txn->acct_addr_cnt             ? 'i' : 'l';
        acct_flags[ 3 ] = '\0';

        off = fd_bam_dump_appendf( msg, msg_sz, off, "%s%lu=%u/%s/%s",
                                   j ? ", " : "",
                                   j,
                                   (uint)acct,
                                   acct_flags,
                                   acct_descr );
      }
      if( FD_UNLIKELY( shown < (ulong)instr->acct_cnt ) )
        off = fd_bam_dump_appendf( msg, msg_sz, off, ", ... +%u more", (uint)instr->acct_cnt - (uint)shown );
      off = fd_bam_dump_appendf( msg, msg_sz, off, "]\n" );
    }
  }

  return off;
}

static int
fd_bam_should_dump_batch( fd_bam_tile_t * ctx,
                          ulong           max_schedule_slot ) {
  if( FD_UNLIKELY( ctx->dump_bam_mode==FD_BAM_DEBUG_DUMP_MODE_ALL ) ) return 1;
  if( FD_LIKELY( ctx->dump_bam_mode!=FD_BAM_DEBUG_DUMP_MODE_SLOT_FIRST ) ) return 0;

  if( FD_LIKELY( ctx->dump_bam_last_slot_valid && ctx->dump_bam_last_slot==max_schedule_slot ) ) return 0;

  ctx->dump_bam_last_slot       = max_schedule_slot;
  ctx->dump_bam_last_slot_valid = 1U;
  return 1;
}

/* fd_bam_decode_packet decodes the bam_types.Packet in into the next
   packet view of state.  Returns 1 while the packet parsed and passed
   basic validation.  Transaction bytes remain a view into the receive
   buffer until the enclosing message commits. */
static int
fd_bam_decode_packet( fd_bam_tile_t *      ctx,
                      fd_bam_batch_ctx_t * state,
                      fd_pb_inbuf_t *      in ) {
  fd_bam_packet_view_t * packet = &state->packets[ state->packet_cnt ];
  packet->payload    = in->cur;
  packet->payload_sz = 0U;
  fd_bam_pb_meta_t meta = {0};

  while( fd_pb_inbuf_sz( in ) ) {
    fd_pb_tlv_t tlv[1];
    if( FD_UNLIKELY( !fd_pb_dec_tlv( in, tlv ) ) ) goto malformed;
    switch( tlv->field_id ) {
    case FD_BAM_PB_PACKET_DATA_TAG: {
      uchar const * data = fd_pb_tlv_bytes( in, tlv );
      if( FD_UNLIKELY( !data ) ) goto malformed;
      if( FD_UNLIKELY( tlv->len>FD_TXN_MTU ) ) {
        ctx->metrics.ingress_packet_oversize_cnt++;
        state->has_deser_err = 1U;
        state->deser_reason  = FD_BAM_PB_DESERIALIZATION_ERROR_REASON_SANITIZE_ERROR;
        state->deser_index   = state->packet_cnt;
        FD_LOG_WARNING(( "Received AtomicTxnBatch packet exceeding protobuf payload capacity (%lu>%lu bytes)",
                         tlv->len, FD_TXN_MTU ));
        return 0;
      }
      packet->payload    = data;
      packet->payload_sz = (ushort)tlv->len;
      fd_pb_inbuf_skip( in, tlv->len );
      break;
    }
    case FD_BAM_PB_PACKET_META_TAG:
      /* Repeated metas merge */
      if( FD_UNLIKELY( !fd_pb_dec_submsg( in, tlv, NULL, &fd_bam_pb_meta_desc, &meta ) ) ) goto malformed;
      break;
    default:
      if( FD_UNLIKELY( !fd_pb_dec_skip( in, tlv ) ) ) goto malformed;
      break;
    }
  }

  _Bool const packet_revert_on_error = meta.has_flags && meta.flags.revert_on_error;
  if( FD_UNLIKELY( state->packet_cnt && state->revert_on_error != packet_revert_on_error ) ) {
    FD_LOG_WARNING(( "AtomicTxnBatch contains mixed revert_on_error flags" ));
    state->has_deser_err = 1U;
    state->deser_reason  = FD_BAM_PB_DESERIALIZATION_ERROR_REASON_INCONSISTENT_BUNDLE;
    state->deser_index   = 0U;
    return 0;
  }
  state->revert_on_error = packet_revert_on_error;

  state->packet_cnt++;
  return 1;

malformed:
  state->packet_decode_failed = 1U;
  return 0;
}

/* fd_bam_decode_batch decodes the bam_types.AtomicTxnBatch in into batch
   and state.  Returns 1 on success.  On failure, state's has_deser_err
   or packet_decode_failed tells whether a packet was at fault. */
static int
fd_bam_decode_batch( fd_bam_tile_t *                ctx,
                     fd_bam_batch_ctx_t *           state,
                     fd_bam_pb_atomic_txn_batch_t * batch,
                     fd_pb_inbuf_t *                in ) {
  while( fd_pb_inbuf_sz( in ) ) {
    fd_pb_tlv_t tlv[1];
    if( FD_UNLIKELY( !fd_pb_dec_tlv( in, tlv ) ) ) return 0;
    switch( tlv->field_id ) {
    case FD_BAM_PB_ATOMIC_TXN_BATCH_SEQ_ID_TAG:
      if( FD_UNLIKELY( !fd_pb_dec_uint32( tlv, &batch->seq_id ) ) ) return 0;
      break;
    case FD_BAM_PB_ATOMIC_TXN_BATCH_MAX_SCHEDULE_SLOT_TAG:
      if( FD_UNLIKELY( !fd_pb_dec_uint64( tlv, &batch->max_schedule_slot ) ) ) return 0;
      break;
    case FD_BAM_PB_ATOMIC_TXN_BATCH_PACKETS_TAG: {
      /* A packet past the batch end fails the batch.  Otherwise the
         packet count is checked before the wire type, so a sixth
         packet is a sanitize error whatever its encoding. */
      fd_pb_inbuf_t packet[1];
      if( FD_UNLIKELY( tlv->wire_type==FD_PB_WIRE_TYPE_LEN && !fd_pb_tlv_submsg( in, tlv, packet ) ) ) return 0;
      if( FD_UNLIKELY( state->packet_cnt>=FD_BAM_MAX_TXN_PER_ATOMIC_BATCH ) ) {
        FD_LOG_WARNING(( "Received AtomicTxnBatch exceeding max bundle size, already have %u txns", state->packet_cnt ));
        state->has_deser_err = 1U;
        state->deser_reason  = FD_BAM_PB_DESERIALIZATION_ERROR_REASON_SANITIZE_ERROR;
        state->deser_index   = 0U;
        return 0;
      }
      if( FD_UNLIKELY( tlv->wire_type!=FD_PB_WIRE_TYPE_LEN ) ) {
        state->packet_decode_failed = 1U;
        return 0;
      }
      in->cur = packet->end;
      if( FD_UNLIKELY( !fd_bam_decode_packet( ctx, state, packet ) ) ) return 0;
      break;
    }
    default:
      if( FD_UNLIKELY( !fd_pb_dec_skip( in, tlv ) ) ) return 0;
      break;
    }
  }
  return 1;
}

static fd_bam_slot_ingress_timing_t *
fd_bam_record_batch_ingress_timing( fd_bam_tile_t *            ctx,
                                    fd_bam_batch_ctx_t const * state,
                                    ulong                      max_schedule_slot ) {
  ulong leader_slot = ctx->bam_leader_state.slot;
  long  rx_ts_ns    = state->ingress_rx_ts_ns;
  long  slot_end_ns = state->ingress_slot_end_ns;
  uchar packet_cnt  = state->packet_cnt;

  if( FD_UNLIKELY( !packet_cnt ) ) return NULL;

  if( FD_UNLIKELY( !slot_end_ns && max_schedule_slot==leader_slot ) ) {
    slot_end_ns = ctx->bam_leader_state.slot_end_ns;
  }

  fd_bam_slot_ingress_timing_t * entry =
      fd_bam_slot_ingress_timing_query_or_insert( ctx, max_schedule_slot, leader_slot );
  if( FD_UNLIKELY( !entry ) ) return NULL;

  if( FD_LIKELY( slot_end_ns ) ) {
    entry->slot_end_ns = slot_end_ns;
    entry->first_rx_after_slot_end = (uchar)( entry->first_rx_ts_ns > slot_end_ns );
  }

  _Bool have_slot_end = !!entry->slot_end_ns;
  _Bool first_observation = !( entry->txn_before_slot_end |
                               entry->txn_after_slot_end  |
                               entry->txn_unknown_slot_end );
  _Bool after_slot_end = have_slot_end
    ? rx_ts_ns > entry->slot_end_ns
    : !!( leader_slot!=ULONG_MAX && max_schedule_slot < leader_slot );
  if( FD_UNLIKELY( first_observation ) ) {
    entry->first_rx_ts_ns          = rx_ts_ns;
    entry->first_rx_after_slot_end = (uchar)after_slot_end;
  }

  uint * txn_bucket = &entry->txn_unknown_slot_end;
  if( FD_LIKELY( have_slot_end ) ) {
    txn_bucket = after_slot_end ? &entry->txn_after_slot_end : &entry->txn_before_slot_end;
  }
  *txn_bucket = fd_uint_sat_add( *txn_bucket, (uint)packet_cnt );

  return entry;
}

static _Bool
fd_bam_validate_batch( fd_bam_tile_t *                      ctx,
                       fd_bam_batch_ctx_t *                 state,
                       fd_bam_pb_atomic_txn_batch_t const * batch,
                       fd_bam_parsed_batch_t *              parsed ) {
  if( FD_UNLIKELY( ctx->bam_leader_state.slot!=ULONG_MAX &&
                   batch->max_schedule_slot<ctx->bam_leader_state.slot ) ) {
    /* Stale scheduler work still contributes to slot-ingress timing for the
       hinted slot even though it will never be published.  This preserves the
       receive-time accounting used by BAM ingress-vs-slot-end metrics. */
    fd_bam_record_batch_ingress_timing( ctx, state, batch->max_schedule_slot );
    fd_bam_bundle_result_t res = fd_bam_result_base( batch->seq_id, ctx->scheduler_gen, batch->max_schedule_slot, state->packet_cnt );
    res.scheduling_error = FD_BAM_SCHED_ERR_OUTSIDE_SLOT;
    fd_bam_enqueue_result( ctx, &res );
    return 0;
  }

  if( FD_UNLIKELY( state->packet_cnt == 0U ) ) {
    ctx->metrics.ingress_batch_rejected_cnt[ FD_METRICS_ENUM_BAM_INGRESS_BATCH_REJECT_REASON_V_EMPTY_BATCH_IDX ]++;
    fd_bam_bundle_result_t res = fd_bam_result_base( batch->seq_id, ctx->scheduler_gen, batch->max_schedule_slot, state->packet_cnt );
    res.bundle_err   = FD_BAM_BUNDLE_ERR_DESER;
    res.deser_reason = FD_BAM_PB_DESERIALIZATION_ERROR_REASON_EMPTY;
    fd_bam_enqueue_result( ctx, &res );
    return 0;
  }

  /* As in jito-solana, only revert_on_error batches may carry more than
     one transaction. */
  if( FD_UNLIKELY( !state->revert_on_error && state->packet_cnt>1U ) ) {
    ctx->metrics.ingress_batch_rejected_cnt[ FD_METRICS_ENUM_BAM_INGRESS_BATCH_REJECT_REASON_V_INVALID_BATCH_IDX ]++;
    fd_bam_bundle_result_t res = fd_bam_result_base( batch->seq_id, ctx->scheduler_gen, batch->max_schedule_slot, state->packet_cnt );
    res.bundle_err   = FD_BAM_BUNDLE_ERR_DESER;
    res.deser_reason = FD_BAM_PB_DESERIALIZATION_ERROR_REASON_INCONSISTENT_BUNDLE;
    res.deser_index  = 0U;
    fd_bam_enqueue_result( ctx, &res );
    return 0;
  }

  for( uchar i=0U; i<state->packet_cnt; i++ ) {
    fd_bam_packet_view_t * packet = &state->packets[ i ];
    parsed->txn_t_sz[ i ] = (ushort)fd_txn_parse( packet->payload, packet->payload_sz, parsed->txn_t[ i ], NULL );
    if( FD_UNLIKELY( !parsed->txn_t_sz[ i ] ) ) continue;
    if( FD_LIKELY( !fd_bam_txn_is_simple_vote( (fd_txn_t const *)parsed->txn_t[ i ], packet->payload ) ) ) continue;
    ctx->metrics.ingress_batch_rejected_cnt[ FD_METRICS_ENUM_BAM_INGRESS_BATCH_REJECT_REASON_V_VOTE_TXN_IDX ]++;
    fd_bam_bundle_result_t res = fd_bam_result_base( batch->seq_id, ctx->scheduler_gen, batch->max_schedule_slot, state->packet_cnt );
    res.bundle_err   = FD_BAM_BUNDLE_ERR_DESER;
    res.deser_reason = FD_BAM_PB_DESERIALIZATION_ERROR_REASON_VOTE_TRANSACTION_FAILURE;
    res.deser_index  = i;
    fd_bam_enqueue_result( ctx, &res );
    return 0;
  }

  return 1;
}

void
fd_bam_publish_batch( fd_bam_tile_t *                      ctx,
                      fd_bam_batch_ctx_t *                 state,
                      fd_bam_pb_atomic_txn_batch_t const * batch,
                      fd_bam_parsed_batch_t const *        parsed ) {
  ulong max_schedule_slot = batch->max_schedule_slot;
  uchar packet_cnt = state->packet_cnt;
  ulong leader_slot = ctx->bam_leader_state.slot;
  fd_bam_slot_ingress_timing_t * entry =
      fd_bam_record_batch_ingress_timing( ctx, state, max_schedule_slot );

  if( FD_UNLIKELY( fd_bam_should_dump_batch( ctx, max_schedule_slot ) ) ) {
    char * msg = fd_bam_dump_log_buf;
    fd_bam_slot_ingress_timing_t const empty_entry = {0};
    fd_bam_slot_ingress_timing_t const * timing = entry ? entry : &empty_entry;
    long first_rx_ts_ns = timing->first_rx_ts_ns;
    long slot_end_ns    = timing->slot_end_ns ? timing->slot_end_ns : state->ingress_slot_end_ns;
    if( FD_UNLIKELY( !slot_end_ns && max_schedule_slot==leader_slot ) ) slot_end_ns = ctx->bam_leader_state.slot_end_ns;

    /* Emit one NOTICE record per bundle so unrelated logs cannot split txn details apart. */
    ulong off = fd_bam_dump_appendf( msg, FD_BAM_DUMP_LOG_BUF_SZ, 0UL,
                               "BAM rx bundle: seq_id=%u max_schedule_slot=%lu txns=%u mode=%s\n",
                               batch->seq_id,
                               batch->max_schedule_slot,
                               (uint)packet_cnt,
                               state->revert_on_error ? "atomic" : "independent" );
    for( uchar i=0U; i<packet_cnt; i++ ) {
      if( FD_UNLIKELY( i ) ) off = fd_bam_dump_appendf( msg, FD_BAM_DUMP_LOG_BUF_SZ, off, "\n" );
      off = fd_bam_dump_append_inbound_txn( msg,
                                            FD_BAM_DUMP_LOG_BUF_SZ,
                                            off,
                                            i,
                                            packet_cnt,
                                            &state->packets[ i ] );
    }
    off = fd_bam_dump_appendf( msg, FD_BAM_DUMP_LOG_BUF_SZ, off,
                               "\nfiredancer_slot_timing: max_schedule_slot=%lu first_rx_ns=%ld first_rx_minus_slot_end_ns=%ld first_rx_after_slot_end=%u txns_before_slot_end=%lu txns_after_slot_end=%lu txns_unknown_slot_end=%lu current_leader_slot=%lu",
                               max_schedule_slot,
                               first_rx_ts_ns,
                               first_rx_ts_ns && slot_end_ns ? first_rx_ts_ns - slot_end_ns : 0L,
                               (uint)timing->first_rx_after_slot_end,
                               (ulong)timing->txn_before_slot_end,
                               (ulong)timing->txn_after_slot_end,
                               (ulong)timing->txn_unknown_slot_end,
                               leader_slot );
    FD_LOG_NOTICE(( "%s", msg ));
  }

  if( FD_UNLIKELY( bam_pending_txn_avail( ctx->pending_txns ) < (ulong)packet_cnt ) ) {
    ctx->metrics.transaction_rejected_backpressure_cnt += packet_cnt;
    fd_bam_bundle_result_t res = fd_bam_result_base( batch->seq_id, ctx->scheduler_gen, batch->max_schedule_slot, packet_cnt );
    res.scheduling_error = FD_BAM_SCHED_ERR_CONTAINER_FULL;
    fd_bam_enqueue_result( ctx, &res );
    return;
  }

  for( uchar i=0; i<packet_cnt; i++ ) {
    fd_bam_packet_view_t const * packet = &state->packets[ i ];
    fd_bam_pending_txn_t * pending = bam_pending_txn_push_tail_nocopy( ctx->pending_txns );
    pending->payload_sz                  = packet->payload_sz;
    pending->txn_t_sz                    = parsed->txn_t_sz[ i ];
    pending->seq_id                      = batch->seq_id;
    pending->first_seen_nanos            = state->ingress_rx_ts_ns;
    pending->max_schedule_slot           = max_schedule_slot;
    pending->batch_idx                   = i;
    pending->batch_cnt                   = packet_cnt;
    pending->revert_on_error             = (uchar)state->revert_on_error;
    fd_memcpy( pending->payload, packet->payload, packet->payload_sz );
    fd_memcpy( pending->txn_t, parsed->txn_t[ i ], parsed->txn_t_sz[ i ] );
  }
}

typedef struct {
  uint  seq_id;
  ulong max_schedule_slot;
  uchar has_seq_id;
} fd_bam_batch_identity_t;

/* Extract only the fields needed to attribute a malformed or overflow
   batch.  Valid in-range batches skip this second pass entirely.
   Returns 1 if the whole batch decoded. */
static int
fd_bam_decode_batch_identity( fd_pb_inbuf_t *           in,
                              fd_bam_batch_identity_t * identity ) {
  *identity = (fd_bam_batch_identity_t){0};
  while( fd_pb_inbuf_sz( in ) ) {
    fd_pb_tlv_t tlv[1];
    if( FD_UNLIKELY( !fd_pb_dec_tlv( in, tlv ) ) ) return 0;
    switch( tlv->field_id ) {
    case FD_BAM_PB_ATOMIC_TXN_BATCH_SEQ_ID_TAG:
      if( FD_UNLIKELY( !fd_pb_dec_uint32( tlv, &identity->seq_id ) ) ) return 0;
      identity->has_seq_id = 1U;
      break;
    case FD_BAM_PB_ATOMIC_TXN_BATCH_MAX_SCHEDULE_SLOT_TAG:
      if( FD_UNLIKELY( !fd_pb_dec_uint64( tlv, &identity->max_schedule_slot ) ) ) return 0;
      break;
    default:
      if( FD_UNLIKELY( !fd_pb_dec_skip( in, tlv ) ) ) return 0;
      break;
    }
  }
  return 1;
}

/* fd_bam_note_unknown_field logs that a scheduler message carried a
   field this build does not know, at most once per
   FD_BAM_UNKNOWN_FIELD_NOTICE_INTERVAL_NS. */
static void
fd_bam_note_unknown_field( fd_bam_tile_t * ctx,
                           long            rx_ts_ns,
                           char const *    msg_name,
                           uint            tag ) {
  if( FD_LIKELY( rx_ts_ns-ctx->bam_unknown_field_notice_ns<FD_BAM_UNKNOWN_FIELD_NOTICE_INTERVAL_NS ) ) return;
  ctx->bam_unknown_field_notice_ns = rx_ts_ns;
  FD_LOG_NOTICE(( "Ignoring unknown %s field (tag=%u); BAM node schema is newer than this build", msg_name, tag ));
}

/* Decodes a bam_types.MultipleAtomicTxnBatch wrapper into staged state.
   Returns 1 once the wrapper bytes were consumed, including handled per-batch
   rejects. Returns 0 on wrapper protobuf failures. No transaction publish
   occurs in this stage. */
static int
fd_bam_decode_multiple_atomic_txn_batch( fd_bam_tile_t *                ctx,
                                         fd_pb_inbuf_t *                in,
                                         long                           rx_ts_ns,
                                         ulong                          leader_slot_at_rx,
                                         long                           leader_slot_end_ns_at_rx,
                                         fd_bam_decoded_multi_batch_t * decoded_multi ) {
  /* Only the counters below can be bumped between here and the last
     FD_BAM_MULTI_DECODE_FAIL(), so snapshotting the whole fd_bam_metrics_t
     (which carries histograms) would copy ~1KB per scheduler message to
     roll back three ulongs.  The static assert exists so that growing
     fd_bam_metrics_t forces a re-check of this list. */
  FD_STATIC_ASSERT( sizeof(fd_bam_metrics_t)==1056UL, fd_bam_multi_decode_rollback_set );
  ulong *      invalid_cnt              = &ctx->metrics.ingress_batch_rejected_cnt[ FD_METRICS_ENUM_BAM_INGRESS_BATCH_REJECT_REASON_V_INVALID_BATCH_IDX ];
  ulong const  invalid_before           = *invalid_cnt;
  ulong const  oversize_before          = ctx->metrics.ingress_packet_oversize_cnt;
  ulong const  dropped_before           = ctx->metrics.feedback_results_dropped_cnt;
  ushort const results_tail_before      = ctx->bam_results_tail;
  ushort const feedback_depth_before    = ctx->feedback_queue_depth;

#define FD_BAM_MULTI_DECODE_ROLLBACK() do {                                    \
    *invalid_cnt                              = invalid_before;                \
    ctx->metrics.ingress_packet_oversize_cnt  = oversize_before;               \
    ctx->metrics.feedback_results_dropped_cnt = dropped_before;                \
    ctx->bam_results_tail                     = results_tail_before;           \
    ctx->feedback_queue_depth                 = feedback_depth_before;         \
  } while(0)
#define FD_BAM_MULTI_DECODE_FAIL() do {                                                                    \
    FD_BAM_MULTI_DECODE_ROLLBACK();                                                                        \
    return 0;                                                                                              \
  } while(0)

  uint seen_batch_count = 0U;
  uint batch_cnt        = 0U;

  while( fd_pb_inbuf_sz( in ) ) {
    fd_pb_tlv_t tlv[1];
    if( FD_UNLIKELY( !fd_pb_dec_tlv( in, tlv ) ) ) FD_BAM_MULTI_DECODE_FAIL();
    if( FD_UNLIKELY( tlv->field_id==FD_BAM_PB_MULTIPLE_ATOMIC_TXN_BATCH_MSS_PADDING_TAG ) ) {
      /* The node may pad the first scheduler message of a leader window.
         Padding does not count toward the atomic-batch limit. */
      if( FD_UNLIKELY( tlv->wire_type!=FD_PB_WIRE_TYPE_LEN || !fd_pb_dec_skip( in, tlv ) ) ) FD_BAM_MULTI_DECODE_FAIL();
      continue;
    }
    if( FD_UNLIKELY( tlv->field_id!=FD_BAM_PB_MULTIPLE_ATOMIC_TXN_BATCH_BATCHES_TAG ) ) {
      /* proto3: skip fields newer than this schema.  They do not count
         toward the batch limit; malformed ones roll back. */
      if( FD_UNLIKELY( !fd_pb_dec_skip( in, tlv ) ) ) FD_BAM_MULTI_DECODE_FAIL();
      fd_bam_note_unknown_field( ctx, rx_ts_ns, "MultipleAtomicTxnBatch", tlv->field_id );
      continue;
    }

    fd_pb_inbuf_t batch_in[1];
    if( FD_UNLIKELY( !fd_pb_tlv_submsg( in, tlv, batch_in ) ) ) FD_BAM_MULTI_DECODE_FAIL();
    in->cur = batch_in->end;

    if( FD_UNLIKELY( seen_batch_count >= FD_BAM_MAX_ATOMIC_BATCHES_PER_MESSAGE ) ) {
      /* Scheduler messages are atomic at the wrapper boundary.  Once a ninth
         batch appears, roll back staged rejects and publish none of the first
         eight batches.  Do not scan attacker-controlled overflow entries. */
      FD_LOG_WARNING(( "MultipleAtomicTxnBatch exceeded max batch count (%u>%u)",
                       seen_batch_count + 1U,
                       FD_BAM_MAX_ATOMIC_BATCHES_PER_MESSAGE ));
      FD_BAM_MULTI_DECODE_ROLLBACK();
      ctx->metrics.ingress_message_rejected_cnt[ FD_METRICS_ENUM_BAM_INGRESS_MESSAGE_REJECT_REASON_V_OVERFLOW_MESSAGE_IDX ]++;
      return 0;
    }

    seen_batch_count++;

    /* Decode the batch into staged state only.  packets[] is not reset
       because each zero-copy view is written before packet_cnt advances,
       so only [0,packet_cnt) is ever read. */
    fd_pb_inbuf_t const            identity_in = *batch_in;
    fd_bam_batch_ctx_t *           state       = &decoded_multi->states [ batch_cnt ];
    fd_bam_pb_atomic_txn_batch_t * batch       = &decoded_multi->batches[ batch_cnt ];
    state->packet_cnt           = 0U;
    state->revert_on_error      = 0;
    state->has_deser_err        = 0U;
    state->packet_decode_failed = 0U;
    *batch = (fd_bam_pb_atomic_txn_batch_t){0};
    if( FD_LIKELY( fd_bam_decode_batch( ctx, state, batch, batch_in ) ) ) {
      state->ingress_rx_ts_ns    = rx_ts_ns;
      state->ingress_slot_end_ns = batch->max_schedule_slot==leader_slot_at_rx ? leader_slot_end_ns_at_rx : 0L;
      batch_cnt++;
      continue;
    }
    (*invalid_cnt)++;
    FD_LOG_WARNING(( "Protobuf decode of (bam_types.AtomicTxnBatch) failed" ));

    /* Re-read only the identity fields, from the start of the batch. */
    fd_bam_batch_identity_t identity;
    fd_pb_inbuf_t           identity_buf = identity_in;
    int const identity_ok = fd_bam_decode_batch_identity( &identity_buf, &identity );

    if( (identity.has_seq_id || identity_ok) && state->has_deser_err ) {
      fd_bam_bundle_result_t res = fd_bam_result_base( identity.seq_id, ctx->scheduler_gen, identity.max_schedule_slot, state->packet_cnt );
      res.bundle_err   = FD_BAM_BUNDLE_ERR_DESER;
      res.deser_reason = state->deser_reason;
      res.deser_index  = state->deser_index;
      fd_bam_enqueue_result( ctx, &res );
    } else {
      FD_LOG_WARNING(( "Unable to attribute malformed AtomicTxnBatch (%s)",
                       state->packet_decode_failed ? "nested Packet decode failed"
                                                   : (identity_ok ? "missing seq_id" : "malformed AtomicTxnBatch") ));
    }
  }

  decoded_multi->batch_cnt = batch_cnt;

  if( FD_UNLIKELY( seen_batch_count == 0U ) ) {
    FD_LOG_WARNING(( "MultipleAtomicTxnBatch contained no AtomicTxnBatch entries" ));
    ctx->metrics.ingress_message_rejected_cnt[ FD_METRICS_ENUM_BAM_INGRESS_MESSAGE_REJECT_REASON_V_EMPTY_MESSAGE_IDX ]++;
  }
#undef FD_BAM_MULTI_DECODE_FAIL
#undef FD_BAM_MULTI_DECODE_ROLLBACK
  return 1;
}

/* Decodes bam_api.SchedulerResponse (versioned envelope) using a two-phase
   stage/commit flow. Envelope decode failures and unsupported versions bump
   bam_client_failed, while handled AtomicTxnBatch rejects stay in
   bam_ingress_batch_rejected or bam_ingress_message_rejected. */
void
fd_bam_handle_scheduler_response( fd_bam_tile_t * ctx,
                                  void const *    data,
                                  ulong           data_sz,
                                  long            rx_ts_ns ) {
  ulong leader_slot_at_rx = ctx->bam_leader_state.slot;
  long  leader_slot_end_ns_at_rx = ctx->bam_leader_state.slot_end_ns;

  char const *  err                     = "malformed SchedulerResponse";
  uint          unsupported_version_tag = 0U;
  _Bool         has_v0                  = 0;
  fd_pb_inbuf_t v0[1];
  uint          selected_tag            = 0U;
  fd_pb_inbuf_t selected[1];

  fd_pb_inbuf_t in[1];
  fd_pb_inbuf_init( in, data, data_sz );
  while( fd_pb_inbuf_sz( in ) ) {
    fd_pb_tlv_t tlv[1];
    if( FD_UNLIKELY( !fd_pb_dec_tlv( in, tlv ) || tlv->wire_type!=FD_PB_WIRE_TYPE_LEN ) ) goto fail;
    if( FD_UNLIKELY( tlv->field_id!=FD_BAM_PB_SCHEDULER_RESPONSE_V0_TAG ) ) {
      unsupported_version_tag = tlv->field_id;
      if( FD_UNLIKELY( !fd_pb_dec_skip( in, tlv ) ) ) goto fail;
      continue;
    }
    if( FD_UNLIKELY( !fd_pb_tlv_submsg( in, tlv, v0 ) ) ) goto fail;
    in->cur = v0->end;
    has_v0  = 1;
  }

  if( FD_UNLIKELY( !has_v0 ) ) {
    /* Like jito-solana, disconnect without a v0 wrapper */
    if( unsupported_version_tag ) {
      FD_LOG_WARNING(( "Unsupported SchedulerResponse version (tag=%u); scheduling reset", unsupported_version_tag ));
      ctx->metrics.failure_cnt[ FD_METRICS_ENUM_BAM_CLIENT_FAILURE_REASON_V_UNSUPPORTED_VERSION_IDX ]++;
    } else {
      ctx->metrics.failure_cnt[ FD_METRICS_ENUM_BAM_CLIENT_FAILURE_REASON_V_SCHEDULER_ENVELOPE_DECODE_IDX ]++;
      FD_LOG_WARNING(( "Protobuf decode of (bam_api.SchedulerResponse) missing version; scheduling reset" ));
    }
    ctx->defer_reset = 1;
    return;
  }

  /* The last variant wins.  Earlier ones are only bounds checked. */
  err = "malformed SchedulerResponseV0";
  while( fd_pb_inbuf_sz( v0 ) ) {
    fd_pb_tlv_t tlv[1];
    if( FD_UNLIKELY( !fd_pb_dec_tlv( v0, tlv ) ) ) goto fail;
    switch( tlv->field_id ) {
    case FD_BAM_PB_SCHEDULER_RESPONSE_V0_HEART_BEAT_TAG:
    case FD_BAM_PB_SCHEDULER_RESPONSE_V0_MULTIPLE_ATOMIC_TXN_BATCH_TAG:
    case FD_BAM_PB_SCHEDULER_RESPONSE_V0_PING_TAG:
      if( FD_UNLIKELY( !fd_pb_tlv_submsg( v0, tlv, selected ) ) ) goto fail;
      v0->cur      = selected->end;
      selected_tag = tlv->field_id;
      break;
    default:
      /* Skip variants and fields newer than this schema */
      if( FD_UNLIKELY( !fd_pb_dec_skip( v0, tlv ) ) ) goto fail;
      fd_bam_note_unknown_field( ctx, rx_ts_ns, "SchedulerResponseV0", tlv->field_id );
      break;
    }
  }
  /* Like jito-solana, ignore a response without a known variant */
  if( FD_UNLIKELY( !selected_tag ) ) return;

  switch( selected_tag ) {
  case FD_BAM_PB_SCHEDULER_RESPONSE_V0_HEART_BEAT_TAG: {
    fd_bam_pb_builder_heart_beat_t hb = {0};
    if( FD_UNLIKELY( !fd_pb_decode( &fd_bam_pb_builder_heart_beat_desc, &hb, selected->cur, fd_pb_inbuf_sz( selected ), NULL ) ) ) {
      err = "malformed BuilderHeartBeat";
      goto fail;
    }
    ctx->bam_last_builder_activity_ns = rx_ts_ns;
    /* The node's first BuilderHeartBeat shows it accepted the stream. */
    if( FD_UNLIKELY( !ctx->bam_builder_heartbeat_received && ctx->bam_stream_live ) ) {
      ctx->metrics.stream_transition_cnt[ FD_METRICS_ENUM_BAM_STREAM_TRANSITION_TYPE_V_DOWN_TO_LIVE_IDX ]++;
    }
    ctx->bam_builder_heartbeat_received = 1U;
    if( FD_LIKELY( hb.time_sent_microseconds ) ) {
      ulong tsorig_ns = hb.time_sent_microseconds * 1000UL;
      ulong rx_ts_u   = fd_ulong_if( rx_ts_ns >= 0L, (ulong)rx_ts_ns, 0UL );
      fd_histf_sample( ctx->metrics.builder_heartbeat_arrival_delta_nanos, fd_ulong_sat_sub( rx_ts_u, tsorig_ns ) );
    }
    ctx->metrics.builder_heartbeats_decoded_cnt++;
    break;
  }
  case FD_BAM_PB_SCHEDULER_RESPONSE_V0_MULTIPLE_ATOMIC_TXN_BATCH_TAG: {
    fd_bam_decoded_multi_batch_t * decoded_multi = ctx->decoded_multi;
    if( FD_UNLIKELY( !fd_bam_decode_multiple_atomic_txn_batch( ctx,
                                                               selected,
                                                               rx_ts_ns,
                                                               leader_slot_at_rx,
                                                               leader_slot_end_ns_at_rx,
                                                               decoded_multi ) ) ) {
      err = "malformed MultipleAtomicTxnBatch";
      goto fail;
    }
    ctx->metrics.ingress_multi_message_received_cnt++;
    ctx->metrics.ingress_batch_commit_attempt_cnt += decoded_multi->batch_cnt;
    for( uint i=0U; i<decoded_multi->batch_cnt; i++ ) {
      if( FD_UNLIKELY( !fd_bam_validate_batch( ctx,
                                               &decoded_multi->states [ i ],
                                               &decoded_multi->batches[ i ],
                                               decoded_multi->parsed ) ) ) {
        continue;
      }
      fd_bam_publish_batch( ctx,
                            &decoded_multi->states [ i ],
                            &decoded_multi->batches[ i ],
                            decoded_multi->parsed );
    }
    break;
  }
  case FD_BAM_PB_SCHEDULER_RESPONSE_V0_PING_TAG: {
    fd_bam_pb_ping_t ping = {0};
    if( FD_UNLIKELY( !fd_pb_decode( &fd_bam_pb_ping_desc, &ping, selected->cur, fd_pb_inbuf_sz( selected ), NULL ) ) ) {
      err = "malformed Ping";
      goto fail;
    }
    /* Scheduler proto Ping is only a latency probe. It must be answered on
       the protobuf stream, but it does not refresh the builder-activity
       watchdog or HTTP/2 keepalive state. */
    if( FD_UNLIKELY( !( ctx->grpc_client && ctx->bam_stream && ctx->bam_stream_live ) ) ) break;

    ulong rx_ts_u = fd_ulong_if( rx_ts_ns >= 0L, (ulong)rx_ts_ns, 0UL );
    long  now_ns  = fd_bam_now();
    ulong now_u   = fd_ulong_if( now_ns >= 0L, (ulong)now_ns, 0UL );
    fd_histf_sample( ctx->metrics.scheduler_pong_send_nanos, fd_ulong_sat_sub( now_u, rx_ts_u ) );

    fd_bam_pb_scheduler_message_t msg = {0};
    msg.which_versioned_msg          = FD_BAM_PB_SCHEDULER_MESSAGE_V0_TAG;
    msg.versioned_msg.v0.which_msg   = FD_BAM_PB_SCHEDULER_MESSAGE_V0_PONG_TAG;
    msg.versioned_msg.v0.msg.pong.id = ping.id;

    ulong outcome_idx = FD_METRICS_ENUM_BAM_SCHEDULER_PONG_SEND_RESULT_V_ENQUEUED_IDX;
    int send_ok = fd_bam_grpc_stream_send_msg( ctx->grpc_client, ctx->bam_stream, &fd_bam_pb_scheduler_message_desc, &msg );
    if( FD_UNLIKELY( !send_ok ) ) {
      if( FD_UNLIKELY( !fd_h2_rbuf_is_empty( fd_grpc_client_rbuf_tx( ctx->grpc_client ) ) ) ) {
        outcome_idx = FD_METRICS_ENUM_BAM_SCHEDULER_PONG_SEND_RESULT_V_FRAME_TX_BUSY_IDX;
      } else if( FD_UNLIKELY( fd_grpc_client_request_stream_busy( ctx->grpc_client ) ) ) {
        outcome_idx = FD_METRICS_ENUM_BAM_SCHEDULER_PONG_SEND_RESULT_V_REQUEST_BUSY_IDX;
      } else {
        outcome_idx = FD_METRICS_ENUM_BAM_SCHEDULER_PONG_SEND_RESULT_V_SEND_FAILED_IDX;
        FD_LOG_WARNING(( "Failed to send BAM scheduler pong (id=%u)", ping.id ));
      }
    }
    ctx->metrics.scheduler_pong_send_outcome_cnt[ outcome_idx ]++;
    break;
  }
  }
  return;

fail:
  ctx->metrics.failure_cnt[ FD_METRICS_ENUM_BAM_CLIENT_FAILURE_REASON_V_SCHEDULER_ENVELOPE_DECODE_IDX ]++;
  FD_LOG_WARNING(( "Protobuf decode of (bam_api.SchedulerResponse) failed (%s)", err ));
}
