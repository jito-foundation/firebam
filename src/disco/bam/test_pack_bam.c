/* FireBAM pack tests.  test_pack.c is included verbatim so these tests
   share its fixtures; its main is renamed and not run here. */

#define main              test_pack_upstream_main
#define make_transaction1 test_pack_upstream_make_transaction1
int test_pack_upstream_main( int argc, char ** argv );
#include "../pack/test_pack.c"
#undef make_transaction1
#undef main

#include "../pack/fd_pack_bitset.h"
#include "../pack/fd_pack_unwritable.h"
#include "../fd_txn_m.h"

/* Pack reuses pool slots across tests.  Clear the source fields that
   upstream's make_transaction1 leaves untouched. */
static void
make_transaction1( fd_txn_p_t * txnp,
                   ulong        i,
                   uint         compute,
                   uint         loaded_data_sz,
                   double       priority,
                   char const * writes,
                   char const * reads,
                   ulong *      priority_fees,
                   ulong *      pack_cost_estimate ) {
  txnp->source_tpu  = FD_TXN_M_TPU_SOURCE_UDP;
  txnp->source_ipv4 = 0U;
  txnp->flags       = 0U;
  test_pack_upstream_make_transaction1( txnp, i, compute, loaded_data_sz, priority, writes, reads, priority_fees, pack_cost_estimate );
}

#define UPSTREAM_SKIP_CNT (50UL)

static ulong
bundle_skip_cnt( fd_pack_t const * pack ) {
  return fd_pack_bam_enabled( pack ) ? FD_PACK_BUNDLE_SKIP_CNT : UPSTREAM_SKIP_CNT;
}

/* init_all with bundle metadata, optionally with initializer bundles
   ready. */
static fd_pack_t *
init_all_with_meta( ulong pack_depth,
                    ulong bank_tile_cnt,
                    ulong max_txn_per_microblock,
                    ulong bundle_meta_sz,
                    int   ready ) {
  fd_pack_limits_t limits[1] = { {
    .max_cost_per_block        = FD_PACK_TEST_MAX_COST_PER_BLOCK,
    .max_write_cost_per_acct   = FD_PACK_TEST_MAX_WRITE_COST_PER_ACCT,
    .max_data_bytes_per_block  = MAX_DATA_PER_BLOCK,
    .max_txn_per_microblock    = max_txn_per_microblock,
    .max_microblocks_per_block = MAX_TEST_TXNS,
    .max_allocated_data_per_block = FD_PACK_MAX_ALLOCATED_DATA_PER_BLOCK,
    .max_v1_account_locks         = MAX_TX_ACCOUNT_LOCKS_V0,
  } };
  ulong footprint = fd_pack_footprint( pack_depth, bundle_meta_sz, bank_tile_cnt, limits );
  if( footprint>PACK_SCRATCH_SZ ) FD_LOG_ERR(( "Test required %lu bytes, but scratch was only %lu", footprint, PACK_SCRATCH_SZ ));

  fd_pack_t * pack = fd_pack_join( fd_pack_new( pack_scratch, pack_depth, bundle_meta_sz, bank_tile_cnt, limits, NULL, 0UL, rng ) );

  outcome.microblock_cnt = 0UL;
  for( ulong i=0UL; i<FD_PACK_MAX_EXECLE_TILES; i++ ) {
    outcome.r_accts_in_use[ i ] = aset_null( );
    outcome.w_accts_in_use[ i ] = aset_null( );
  }
  fd_pack_set_rotation_end_ns( pack, LONG_MAX ); /* As init_all: arrivals are fresh */
  if( ready ) fd_pack_set_initializer_bundles_ready( pack );

  return pack;
}

/* Sets out to the test signature for id. */
static void
dup_sig( ulong id, fd_ed25519_sig_t out ) {
  memset( out, 0x5A, sizeof(fd_ed25519_sig_t) );
  FD_STORE( ulong, out, id );
}

static void
dup_sig_set( fd_txn_p_t * txnp, ulong id ) {
  dup_sig( id, txnp->payload + TXN( txnp )->signature_off );
}

/* fd_pack_delete_transaction caches the next signature match before
   deleting the current one, and deleting a bundle member deletes the
   whole bundle.  No bundle repeats a signature, but BAM skips the
   signature dedup cache, so sig0 can be pending in BAM, initializer and
   Block Engine bundles and in TPU (plain and durable nonce)
   transactions at once.  Insert the groups in every order so each chain
   order is walked. */
static void
test_duplicate_sig_delete_across_groups( void ) {
  FD_LOG_NOTICE(( "TEST DUPLICATE SIGNATURE DELETE ACROSS GROUPS" ));
  /* First-signature ids; 900 is sig0 */
# define DUP_GROUP_CNT 6UL
  static ulong const ids [ DUP_GROUP_CNT ][ 2 ] = {
    { 900UL, 901UL }, /* BAM bundle             */
    { 900UL, 0UL   }, /* BAM single             */
    { 902UL, 900UL }, /* Block Engine bundle    */
    { 900UL, 0UL   }, /* TPU transaction        */
    { 900UL, 0UL   }, /* TPU durable nonce      */
    { 900UL, 904UL }, /* BAM initializer bundle */
  };
  static ulong const cnts[ DUP_GROUP_CNT ] = { 2UL, 1UL, 2UL, 1UL, 1UL, 2UL };
  uint const compute = 2000U;

  ulong perm[ DUP_GROUP_CNT ];
  for( ulong g=0UL; g<DUP_GROUP_CNT; g++ ) perm[ g ] = g;
  ulong perm_cnt = 0UL;
  for(;;) {
    fd_pack_t * pack = init_all_with_meta( 128UL, 1UL, 128UL, 0UL, 1 );
    ulong deleted;

    fd_txn_e_t * other = fd_pack_insert_txn_init( pack );
    make_transaction1( other->txnp, 903UL, compute, 32U, 4.0, "Z", "", NULL, NULL );
    dup_sig_set( other->txnp, 903UL );
    FD_TEST( fd_pack_insert_txn_fini( pack, other, 1000UL, &deleted )>=0 && !deleted );

    for( ulong k=0UL; k<DUP_GROUP_CNT; k++ ) {
      ulong g = perm[ k ];
      if( g==3UL || g==4UL ) {
        fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
        if( g==3UL ) make_transaction1( txn->txnp, 900UL, compute, 32U, 5.0, "Y", "", NULL, NULL );
        else       { make_nonce_transaction1( txn->txnp, 900UL, 5.0, 4, 0, 'h' );
                     txn->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_UDP; txn->txnp->source_ipv4 = 0U; txn->txnp->flags = 0U; }
        dup_sig_set( txn->txnp, 900UL );
        int res = fd_pack_insert_txn_fini( pack, txn, g==4UL ? 0UL : 1000UL, &deleted );
        FD_TEST( res==(g==4UL ? FD_PACK_INSERT_ACCEPT_NONCE_NONVOTE_ADD : FD_PACK_INSERT_ACCEPT_NONVOTE_ADD) && !deleted );
        continue;
      }
      fd_txn_e_t * slots[ 2 ];
      fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, cnts[ g ] );
      for( ulong j=0UL; j<cnts[ g ]; j++ ) {
        make_transaction1( bundle[ j ]->txnp, ids[ g ][ j ], compute, 32U, 6.0,
                           (char const[2]){ (char)('A'+3UL*g+j), 0 }, "", NULL, NULL );
        dup_sig_set( bundle[ j ]->txnp, ids[ g ][ j ] );
        if( g!=2UL ) {
          bundle[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
          bundle[ j ]->bam = (fd_txn_bam_t){ .seq_id=(uint)(7000UL+g), .batch_idx=(uchar)j };
        }
      }
      int ib = g==5UL ? FD_PACK_IB_TYPE_BAM : FD_PACK_IB_TYPE_NONE;
      FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, cnts[ g ], 1000UL, ib, NULL, &deleted )>=0 && !deleted );
    }
    FD_TEST( fd_pack_avail_txn_cnt( pack )==10UL );
    FD_TEST( perm_cnt || !fd_pack_verify( pack, pack_verify_scratch ) );

    /* Every group holds sig0, and each bundle goes with its member */
    fd_ed25519_sig_t sig;
    dup_sig( 900UL, sig );
    FD_TEST( fd_pack_delete_transaction( pack, fd_type_pun( &sig ) )==9UL );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    FD_TEST( fd_pack_delete_transaction( pack, fd_type_pun( &sig ) )==0UL );
    static ulong const gone[ 3 ] = { 901UL, 902UL, 904UL };
    for( ulong k=0UL; k<3UL; k++ ) {
      dup_sig( gone[ k ], sig );
      FD_TEST( fd_pack_delete_transaction( pack, fd_type_pun( &sig ) )==0UL );
    }
    dup_sig( 903UL, sig );
    FD_TEST( fd_pack_delete_transaction( pack, fd_type_pun( &sig ) )==1UL );
    FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
    fd_pack_delete( fd_pack_leave( pack ) );
    perm_cnt++;

    /* Next permutation in lexicographic order */
    ulong i = DUP_GROUP_CNT-1UL;
    while( i>0UL && perm[ i-1UL ]>=perm[ i ] ) i--;
    if( !i ) break;
    ulong j = DUP_GROUP_CNT-1UL;
    while( perm[ j ]<=perm[ i-1UL ] ) j--;
    ulong t = perm[ i-1UL ]; perm[ i-1UL ] = perm[ j ]; perm[ j ] = t;
    for( ulong a=i, b=DUP_GROUP_CNT-1UL; a<b; a++, b-- ) { t = perm[ a ]; perm[ a ] = perm[ b ]; perm[ b ] = t; }
  }
  FD_TEST( perm_cnt==720UL );
# undef DUP_GROUP_CNT
}

/* Inserts an ordinary bundle whose member j writes account accts[j]. */
static int
insert_generic_bundle( fd_pack_t *  pack,
                       ulong        first_id,
                       char const * accts,
                       double       priority,
                       int          initializer,
                       void const * meta,
                       ulong *      deleted ) {
  fd_txn_e_t * slots[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  ulong cnt = strlen( accts );
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, cnt );
  for( ulong j=0UL; j<cnt; j++ ) {
    make_transaction1( bundle[j]->txnp, first_id+j, initializer ? 10000U : 2000U, 32U, priority,
                       (char const[2]){ accts[j], 0 }, "", NULL, NULL );
  }
  return fd_pack_insert_bundle_fini( pack, bundle, cnt, 1000UL, initializer, meta, deleted );
}

static ulong
schedule_bundle( fd_pack_t * pack,
                 ulong       bank_tile ) {
  return fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, bank_tile,
                                           FD_PACK_SCHEDULE_BUNDLE, outcome.results );
}

static void
test_bundle_account_conflicts( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 64UL, 1 );
  ulong deleted;
  FD_TEST( insert_generic_bundle( pack, 0UL, "abc", 10.0, 0, NULL, &deleted )>=0 );
  FD_TEST( insert_generic_bundle( pack, 3UL, "de",   9.0, 0, NULL, &deleted )>=0 );
  FD_TEST( insert_generic_bundle( pack, 5UL, "af",   8.0, 0, NULL, &deleted )>=0 ); /* conflicts with the first */

  FD_TEST( schedule_bundle( pack, 0UL )==3UL );
  FD_TEST( schedule_bundle( pack, 1UL )==2UL ); /* no conflict */
  fd_pack_microblock_complete( pack, 1UL );
  FD_TEST( schedule_bundle( pack, 1UL )==0UL ); /* first still outstanding */
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( schedule_bundle( pack, 0UL )==2UL );
  fd_pack_microblock_complete( pack, 0UL );

  fd_pack_delete( fd_pack_leave( pack ) );
}

/* These real-Pack unit fixtures declare all their BAM candidates current-slot
   ready.  The tile tests separately validate the target-slot sidecar.  Always
   obtain a fresh view, including Failed-state and initializer candidates. */
static ulong
schedule_slot_ready_bam( fd_pack_t *  pack,
                         ulong        total_cus,
                         ulong        bank_tile,
                         int          flags,
                         fd_txn_e_t * out ) {
  ulong hint;
  fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( pack, !!(flags & FD_PACK_SCHEDULE_BAM_ONLY), &hint, NULL );
  if( candidate ) flags |= FD_PACK_SCHEDULE_BAM_READY;
  return fd_pack_schedule_next_microblock_with_bundle_hint( pack, total_cus, bank_tile, flags, hint, NULL, NULL, out );
}

/* A BAM bundle writing a reserved account holds no bitset reference
   for it, so deleting it while pending (BAM bundles never expire) must
   not release one, in both execution modes and for every reserved
   account. */
static void
test_reserved_bundle_delete( void ) {
  for( ulong k=0UL; k<sizeof(fd_pack_unwritable_tbl)/sizeof(fd_acct_addr_t); k++ )
  for( int alt=0; alt<2; alt++ ) for( int revert=0; revert<2; revert++ ) for( int path=0; path<2; path++ ) {
    if( !memcmp( fd_pack_unwritable_tbl[ k ].b, FD_COMPUTE_BUDGET_PROGRAM_ID, 32UL ) ) continue; /* already a program here */
    fd_pack_t * pack = init_all( 64UL, 2UL, 4UL, &outcome );
    fd_txn_e_t * slots[2];
    fd_ed25519_sig_t sig;
    fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, 2UL );
    for( ulong j=0UL; j<2UL; j++ ) {
      fd_txn_e_t * txne = bundle[j];
      make_transaction1( txne->txnp, j, 1000U, 500U, 11.0, alt ? "" : "A", "", NULL, NULL );
      fd_txn_t * txn = TXN( txne->txnp );
      if( alt ) {
        txn->transaction_version         = FD_TXN_V0;
        txn->addr_table_adtl_cnt          = 1U;
        txn->addr_table_adtl_writable_cnt = 1U;
        txne->alt_accts[0] = fd_pack_unwritable_tbl[ k ];
      } else {
        fd_memcpy( txne->txnp->payload+txn->acct_addr_off+32UL, fd_pack_unwritable_tbl[ k ].b, 32UL );
      }
      txne->txnp->source_tpu    = FD_TXN_M_TPU_SOURCE_BAM;
      txne->bam.seq_id          = 7U;
      txne->bam.scheduler_gen   = 1U;
      txne->bam.batch_idx       = (uchar)j;
      txne->bam.revert_on_error = (uchar)revert;
      if( !j ) fd_memcpy( sig, txne->txnp->payload+txn->signature_off, sizeof(sig) );
    }
    ulong deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 2UL, 1000UL, 0, NULL, &deleted )>=0 && !deleted );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
    if( path ) FD_TEST( fd_pack_delete_bam_bundle( pack, (fd_ed25519_sig_t const *)&sig, 7U, 1U )==2UL );
    else       FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)&sig )==2UL );
    FD_TEST( !fd_pack_avail_txn_cnt( pack ) && !fd_pack_verify( pack, pack_verify_scratch ) );
  }
}

/* Ordinary bundles writing reserved accounts are rejected; both BAM
   execution modes demote them, for every reserved account.  Nonreserved
   reads and writes must still conflict normally. */
static void
test_reserved_bundle_permissions( void ) {
  for( ulong k=0UL; k<sizeof(fd_pack_unwritable_tbl)/sizeof(fd_acct_addr_t); k++ )
  for( int alt=0; alt<2; alt++ ) for( int mode=0; mode<3; mode++ ) {
    if( !memcmp( fd_pack_unwritable_tbl[ k ].b, FD_COMPUTE_BUDGET_PROGRAM_ID, 32UL ) ) continue; /* already a program here */
    fd_pack_t * pack = init_all( 64UL, 2UL, 4UL, &outcome );
    fd_pack_set_initializer_bundles_ready( pack );
    fd_txn_e_t * slots[2];
    ulong costs[4];
    for( ulong b=0UL; b<2UL; b++ ) {
      fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, 2UL );
      for( ulong j=0UL; j<2UL; j++ ) {
        fd_txn_e_t * txne = bundle[j];
        make_transaction1( txne->txnp, 2UL*b+j, 1000U, 500U, 11.0,
                           alt ? (b ? "" : "R") : (b ? "A" : "AR"), "", NULL, NULL );
        fd_txn_t * txn = TXN( txne->txnp );
        if( alt ) {
          txn->transaction_version         = FD_TXN_V0;
          txn->addr_table_adtl_cnt          = 1U;
          txn->addr_table_adtl_writable_cnt = 1U;
          txne->alt_accts[0] = fd_pack_unwritable_tbl[ k ];
        } else {
          fd_memcpy( txne->txnp->payload+txn->acct_addr_off+32UL, fd_pack_unwritable_tbl[ k ].b, 32UL );
        }
        if( mode ) {
          txne->txnp->source_tpu          = FD_TXN_M_TPU_SOURCE_BAM;
          txne->bam.seq_id          = (uint)b;
          txne->bam.scheduler_gen   = 1U;
          txne->bam.batch_idx       = (uchar)j;
          txne->bam.revert_on_error = (uchar)(mode==2);
        }
        costs[2UL*b+j] = fd_pack_compute_cost( txn, txne->txnp->payload, NULL, NULL, NULL, NULL, NULL );
      }
      ulong deleted;
      int rc = fd_pack_insert_bundle_fini( pack, bundle, 2UL, 1000UL, 0, NULL, &deleted );
      FD_TEST( mode ? rc>=0 : rc==FD_PACK_INSERT_REJECT_WRITES_SYSVAR );
      FD_TEST( !deleted );
    }
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    if( !mode ) {
      FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
      continue;
    }
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                     0UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results )==2UL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                     1UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results+2 )==2UL );
    fd_pack_rebate_sum_t _rebater[1];
    fd_pack_rebate_sum_t * rebater = fd_pack_rebate_sum_join( fd_pack_rebate_sum_new( _rebater, 2UL ) );
    union { fd_pack_rebate_t rebate[1]; uchar footprint[USHORT_MAX]; } report;
    for( ulong j=0UL; j<4UL; j++ ) {
      fd_txn_p_t * txnp = outcome.results[j].txnp;
      FD_TEST( !!(txnp->flags & FD_TXN_P_FLAGS_BUNDLE)==(mode!=1) );
      txnp->flags |= FD_TXN_P_FLAGS_EXECUTE_SUCCESS;
      txnp->execle_cu.rebated_cus         = 100U;
      txnp->execle_cu.actual_consumed_cus = (uint)(costs[j]-100UL);
      fd_acct_addr_t const * alt_rebate[1] = { outcome.results[j].alt_accts };
      FD_TEST( !fd_pack_rebate_sum_add_txn( rebater, txnp, alt_rebate, 1UL ) );
    }
    FD_TEST( fd_pack_rebate_sum_report( rebater, report.rebate ) );
    FD_TEST( report.rebate->writer_cnt==5UL ); /* four fee payers and R */
    FD_TEST( report.rebate->total_cost_rebate==400UL );
    fd_pack_rebate_cus( pack, report.rebate );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

    /* The ordinary writer in bundle zero still excludes readers. */
    make_transaction( 4UL, 1000U, 500U, 11.0, "", "R", NULL, NULL );
    FD_TEST( insert( 4UL, pack )>=0 );
    FD_TEST( fd_pack_microblock_complete( pack, 1UL ) );
    FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                              1UL, FD_PACK_SCHEDULE_TXN, outcome.results )==0UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
    FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                              1UL, FD_PACK_SCHEDULE_TXN, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 1UL ) );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  }
}

/* Reserved writes are only admitted, and demoted, for BAM transactions. */
static fd_txn_e_t * const *
insert_reserved_bam_test( fd_pack_t * pack, ulong i, fd_txn_e_t ** slots ) {
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, 1UL );
  make_transaction1( bundle[0]->txnp, i, 1000U, 500U, 11.0, "", "", NULL, NULL );
  bundle[0]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
  bundle[0]->bam = (fd_txn_bam_t){ .seq_id=(uint)i };
  return bundle;
}

static void
test_reserved_fee_payer_and_program_locks( void ) {
  fd_pack_t * pack = init_all( 64UL, 2UL, 1UL, &outcome );
  fd_pack_set_initializer_bundles_ready( pack );
  fd_txn_e_t * slots[1];
  fd_txn_e_t * const * bundle = insert_reserved_bam_test( pack, 0UL, slots );
  fd_txn_e_t * slot = bundle[0];
  /* Pack leaves fee-payer account validation to runtime.  A reserved
     requested-writable payer must never put the null key in a map. */
  fd_memset( slot->txnp->payload+TXN(slot->txnp)->acct_addr_off, 0, 32UL );
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, 0, NULL, &deleted )>=0 );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                   0UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results )==1UL );
  fd_txn_p_t * txnp = outcome.results[0].txnp;
  FD_TEST( fd_txn_is_writable( TXN(txnp), 0 ) );
  ulong cost = (ulong)txnp->pack_cu.non_execution_cus+txnp->pack_cu.requested_exec_plus_acct_data_cus;
  txnp->execle_cu.rebated_cus = (uint)cost; /* runtime rejects this payer */
  txnp->execle_cu.actual_consumed_cus = 0U;
  fd_pack_rebate_sum_t _rebater[1];
  fd_pack_rebate_sum_t * rebater = fd_pack_rebate_sum_join( fd_pack_rebate_sum_new( _rebater, 3UL ) );
  fd_acct_addr_t const * alt[1] = { NULL };
  union { fd_pack_rebate_t rebate[1]; uchar footprint[USHORT_MAX]; } report;
  FD_TEST( !fd_pack_rebate_sum_add_txn( rebater, txnp, alt, 1UL ) );
  FD_TEST( fd_pack_rebate_sum_report( rebater, report.rebate ) );
  FD_TEST( report.rebate->writer_cnt==0UL );
  fd_pack_rebate_cus( pack, report.rebate );
  FD_TEST( fd_pack_current_block_cost( pack )==0UL );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  /* This repair intentionally preserves conservative requested write
     locks for nonreserved invoked programs.  This remains safe whether
     or not the upgradeable loader makes the runtime permission writable. */
  for( int loader=0; loader<2; loader++ ) {
    fd_pack_clear_all( pack );
    fd_pack_set_initializer_bundles_ready( pack );
    for( ulong i=0UL; i<2UL; i++ ) {
      bundle = insert_reserved_bam_test( pack, i, slots );
      slot = bundle[0];
      TXN(slot->txnp)->readonly_unsigned_cnt = 0U; /* requests CB and work program writable */
      if( loader ) {
        TXN(slot->txnp)->transaction_version = FD_TXN_V0;
        TXN(slot->txnp)->addr_table_adtl_cnt = 1U;
        FD_TEST( fd_base58_decode_32( "BPFLoaderUpgradeab1e11111111111111111111111", slot->alt_accts[0].b ) );
      }
      FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, 0, NULL, &deleted )>=0 );
    }
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                     0UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results )==1UL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                     1UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results )==0UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                     1UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 1UL ) );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  }

  /* Only the bundle path admits reserved writes, even from BAM. */
  fd_pack_clear_all( pack );
  slot = fd_pack_insert_txn_init( pack );
  make_transaction1( slot->txnp, 2UL, 1000U, 500U, 11.0, "A", "", NULL, NULL );
  slot->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
  FD_TEST( fd_base58_decode_32( "SysvarC1ock11111111111111111111111111111111",
                                slot->txnp->payload+TXN(slot->txnp)->acct_addr_off+32UL ) );
  FD_TEST( fd_pack_insert_txn_fini( pack, slot, 1000UL, &deleted )==FD_PACK_INSERT_REJECT_WRITES_SYSVAR );
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
}

/* BAM-spec regression: non-revert BAM singles use the bundle treap and keep
   FIFO ordering instead of local fee or seq_id priority.  A non-revert
   batch (always one transaction) enters through the bundle path, but
   leaving the atomic bundle flag on it would route it to bundle
   execution, so the flag is cleared before insertion. */
static void
test_bam_nonrevert_seq_conflict_order( void ) {
  struct {
    ulong  txn_id;
    double priority;
    uint   seq;
  } cases[2] = {
    { 300UL,  3.0, 20U },
    { 301UL, 12.0, 10U },
  };

  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, 64UL, 1 );
  for( ulong i=0UL; i<2UL; i++ ) {
    ulong _deleted;
    fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
    fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
    make_transaction1( bundle[0]->txnp, cases[i].txn_id, 2000U, 32U, cases[i].priority, "x", "", NULL, NULL );
    bundle[0]->txnp->source_tpu          = FD_TXN_M_TPU_SOURCE_BAM;
    bundle[0]->bam = (fd_txn_bam_t){ .seq_id=cases[i].seq };
    bundle[0]->txnp->first_seen_nanos = 1000L+(long)i;
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, 0, NULL, &_deleted )>=0 );
  }

  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_TXN, outcome.results )==0UL );

  for( ulong i=0UL; i<2UL; i++ ) {
    ulong txn_cnt = schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results );
    ulong txn_id = 0UL;
    fd_memcpy( &txn_id, outcome.results[0].txnp->payload + 1UL, sizeof(ulong) );
    FD_TEST( txn_cnt==1UL );
    FD_TEST( txn_id==cases[i].txn_id );
    FD_TEST( !( outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_BUNDLE ) );
    FD_TEST( outcome.results[0].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
    FD_TEST( outcome.results[0].bam.seq_id==cases[i].seq );
    FD_TEST( outcome.results[0].bam.batch_idx==0U );
    FD_TEST( outcome.results[0].bam.revert_on_error==0U );
    FD_TEST( outcome.results[0].txnp->first_seen_nanos==1000L+(long)i );
    fd_pack_microblock_complete( pack, 0UL );
  }

  FD_TEST( fd_pack_avail_txn_cnt( pack )==0UL );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* If BAM override still admits ordinary or Block Engine queues, competing work
   can displace the scheduler's selected order.  Admit BAM work only. */
static void
test_bam_only_schedule_filters_non_bam_work( void ) {
  ulong _deleted;

  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, 64UL, 0 );

  fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
  make_transaction1( txn->txnp, 500UL, 2000U, 32U, 20.0, "a", "", NULL, NULL );
  txn->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_UDP;
  FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &_deleted )>=0 );

  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_TXN | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==0UL );

  txn = fd_pack_insert_txn_init( pack );
  make_transaction1( txn->txnp, 501UL, 2000U, 32U, 1.0, "b", "", NULL, NULL );
  txn->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
  FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &_deleted )>=0 );

  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_TXN | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==0UL );

  fd_pack_clear_all( pack );

  txn = fd_pack_insert_txn_init( pack );
  make_vote_transaction1( txn->txnp, 520UL );
  txn->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_UDP;
  FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &_deleted )>=0 );

  txn = fd_pack_insert_txn_init( pack );
  make_transaction1( txn->txnp, 521UL, 2000U, 32U, 20.0, "a", "", NULL, NULL );
  txn->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_UDP;
  FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &_deleted )>=0 );

  /* Pack has no separate vote queue, so BAM_ONLY suppresses votes like
     any other normal transaction. */
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_TXN | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==0UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );

  fd_pack_clear_all( pack );
  fd_pack_set_initializer_bundles_ready( pack );

  txn = fd_pack_insert_txn_init( pack );
  make_vote_transaction1( txn->txnp, 530UL );
  txn->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_UDP;
  FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &_deleted )>=0 );

  ulong be_meta[ 8 ] = { 11UL };
  ulong bam_meta[ 8 ] = { 22UL };
  fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
  make_transaction1( bundle[0]->txnp, 510UL, 2000U, 32U, 20.0, "b", "", NULL, NULL );
  bundle[0]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, 0, be_meta, &_deleted )>=0 );

  bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
  make_transaction1( bundle[0]->txnp, 511UL, 2000U, 32U, 1.0, "c", "", NULL, NULL );
  bundle[0]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
  bundle[0]->bam = (fd_txn_bam_t){0};
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, 0, bam_meta, &_deleted )>=0 );

  ulong bundle_hint;
  void const * selected_meta;
  fd_txn_e_t const * selected = fd_pack_peek_bundle_candidate( pack, 1, &bundle_hint, &selected_meta );
  FD_TEST( selected && selected->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  FD_TEST( selected_meta && *(ulong const *)selected_meta==11UL ); /* crank metadata is the head's */

  /* The hinted path selects the peeked BAM bundle without another
     traversal, and the pending vote stays suppressed. */
  FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack,
                                                               FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                                               0UL,
                                                               FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_TXN | FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BAM_READY,
                                                               bundle_hint, NULL, NULL,
                                                               outcome.results )==1UL );
  FD_TEST( outcome.results[0].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
  fd_pack_microblock_complete( pack, 0UL );

  selected = fd_pack_peek_bundle_candidate( pack, 0, &bundle_hint, &selected_meta );
  FD_TEST( selected && selected->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( selected_meta && *(ulong const *)selected_meta==11UL );
  FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack,
                                                               FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                                               0UL,
                                                               FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BAM_READY,
                                                               bundle_hint, NULL, NULL,
                                                               outcome.results )==0UL );

  selected = fd_pack_peek_bundle_candidate( pack, 0, &bundle_hint, &selected_meta );
  FD_TEST( selected && selected->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BUNDLE );
  FD_TEST( selected_meta && *(ulong const *)selected_meta==11UL );

  fd_pack_clear_all( pack );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Inserts a bundle of cnt transactions id, id+1, ... that write writes
   and read reads, and returns the delete count.  Zero compute alternates
   1400000 and 1 CUs, exercising integer priority rounding.  With bam,
   member j is BAM work with *bam and batch_idx j, else Block Engine
   work.  alt resolves ALT account X read-only (1) or writable (2), or 56
   distinct writable ALT accounts (3).  A leading 'R' write is the
   reserved System Program.  Non-NULL sigs receives member signatures. */
static ulong
insert_test_bundle( fd_pack_t *          pack,
                    ulong                id,
                    ulong                cnt,
                    uint                 compute,
                    double               priority,
                    char const *         writes,
                    char const *         reads,
                    fd_txn_bam_t const * bam,
                    int                  alt,
                    int                  initializer,
                    void const *         meta,
                    fd_ed25519_sig_t *   sigs ) {
  fd_txn_e_t * slots[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, cnt );
  for( ulong j=0UL; j<cnt; j++ ) {
    fd_txn_e_t * txne = bundle[j];
    make_transaction1( txne->txnp, id+j, compute ? compute : ((j&1UL) ? 1U : 1400000U), 32U, priority,
                       writes, reads, NULL, NULL );
    if( sigs ) fd_memcpy( sigs[j], fd_txn_get_signatures( TXN(txne->txnp), txne->txnp->payload ), sizeof(fd_ed25519_sig_t) );
    txne->txnp->source_tpu = bam ? FD_TXN_M_TPU_SOURCE_BAM : FD_TXN_M_TPU_SOURCE_BUNDLE;
    if( bam ) {
      txne->bam           = *bam;
      txne->bam.batch_idx = (uchar)j;
    }
    if( alt ) {
      /* Resolved accounts follow the static ones, exactly where Pack's
         address iterator obtains resolved ALT locks. */
      uchar alt_cnt = alt==3 ? 56U : 1U;
      TXN(txne->txnp)->transaction_version         = FD_TXN_V0;
      TXN(txne->txnp)->addr_table_adtl_cnt          = alt_cnt;
      TXN(txne->txnp)->addr_table_adtl_writable_cnt = alt>=2 ? alt_cnt : 0U;
      for( ulong k=0UL; k<alt_cnt; k++ ) {
        fd_memset( txne->alt_accts[k].b, 'X', 32UL );
        if( alt==3 ) FD_STORE( ulong, txne->alt_accts[k].b, (id+j)*64UL+k );
      }
    }
    if( writes[0]=='R' ) fd_memset( txne->txnp->payload+TXN(txne->txnp)->acct_addr_off+32UL, 0, 32UL );
  }
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, cnt, 1000UL, initializer, meta, &deleted )>=0 );
  return deleted;
}

static void
insert_mode_test_bundle( fd_pack_t *    pack,
                         ulong          txn_id,
                         uchar          source_tpu,
                         int            initializer_bundle_kind,
                         void const *   meta ) {
  uint compute = fd_uint_if( initializer_bundle_kind==FD_PACK_IB_TYPE_NONE, 2000U, 10000U );
  fd_txn_bam_t const bam = {0};
  insert_test_bundle( pack, txn_id, 1UL, compute, 10.0, "a", "", source_tpu==FD_TXN_M_TPU_SOURCE_BAM ? &bam : NULL,
                      0, initializer_bundle_kind, meta, NULL );
}

/* Pack holds Block Engine bundles arriving outside a leader rotation in a
   small tip-ordered store (pre-rotation bundles).  BAM work must stay out
   of it: the BAM node orders its work, a BAM batch can have no declared
   tip, and BAM scheduling and lookups walk only the pending bundles.
   BAM_ONLY must not fall back to it, and BAM activation retires it like
   every other pending Block Engine bundle. */
static void
test_bam_outside_pre_rotation_bundles( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, 64UL, 1 );
  fd_pack_set_rotation_end_ns( pack, LONG_MIN ); /* Every arrival is outside a rotation */
  ulong be_meta [ 8 ] = { 11UL };
  ulong bam_meta[ 8 ] = { 22UL };

  /* Block Engine work is held, as upstream.  With nothing pending, only
     normal mode may take it. */
  insert_test_bundle( pack, 600UL, 2UL, 2000U, 10.0, "a", "", NULL, 0, 0, be_meta, NULL );
  insert_test_bundle( pack, 605UL, 1UL, 2000U, 10.0, "e", "", NULL, 0, 0, be_meta, NULL );
  FD_TEST( pre_rotation_bundle_cnt( pack )==2UL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==0UL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==0UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==3UL );

  /* BAM work is pending and FIFO, though the later batch declares more
     priority and a full store would otherwise evict by tip. */
  fd_txn_bam_t bam = { .seq_id = 7U, .scheduler_gen = 3U, .revert_on_error = 1 };
  fd_ed25519_sig_t sig7[ 1 ];
  fd_ed25519_sig_t sig8[ 1 ];
  insert_test_bundle( pack, 610UL, 1UL, 2000U, 1.0, "b", "", &bam, 0, 0, bam_meta, sig7 );
  bam.seq_id = 8U;
  insert_test_bundle( pack, 611UL, 1UL, 2000U, 90.0, "c", "", &bam, 0, 0, bam_meta, sig8 );
  FD_TEST( pre_rotation_bundle_cnt( pack )==2UL );
  FD_TEST( fd_pack_contains_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig7, 7U, 3U, 1 ) );
  FD_TEST( fd_pack_contains_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig8, 8U, 3U, 1 ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  /* BAM activation retires held Block Engine work, keeping BAM work */
  FD_TEST( fd_pack_delete_non_bam_bundles( pack )==3UL );
  FD_TEST( pre_rotation_bundle_cnt( pack )==0UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==1UL );
  FD_TEST( outcome.results[0].bam.seq_id==7U );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==1UL );
  FD_TEST( outcome.results[0].bam.seq_id==8U );
  fd_pack_microblock_complete( pack, 0UL );

  /* With BAM enabled but inactive, held Block Engine work schedules as
     upstream through the tile's hinted call. */
  insert_test_bundle( pack, 620UL, 2UL, 2000U, 10.0, "d", "", NULL, 0, 0, be_meta, NULL );
  FD_TEST( pre_rotation_bundle_cnt( pack )==1UL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results )==2UL );
  FD_TEST( pre_rotation_bundle_cnt( pack )==0UL );
  fd_pack_microblock_complete( pack, 0UL );

  fd_pack_clear_all( pack );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Selecting a queued Block Engine initializer in BAM mode applies the wrong
   builder, recipient, and commission.  Initializers must remain source-bound. */
static void
test_initializer_bundle_mode_selection( void ) {
  typedef struct {
    ulong bundle_id;
  } test_meta_t;

  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, sizeof(test_meta_t), 0 );

  test_meta_t const be_meta  = { .bundle_id=31UL };
  test_meta_t const bam_meta = { .bundle_id=32UL };

  insert_mode_test_bundle( pack, 610UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_NONE, &be_meta );

  /* This models the stale Block Engine-derived initializer inserted just
     before Pack observes BAM activation. */
  insert_mode_test_bundle( pack, 611UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_NORMAL, NULL );

  /* BAM work arrives after the stale initializer is already pending. */
  insert_mode_test_bundle( pack, 612UL, FD_TXN_M_TPU_SOURCE_BAM, FD_PACK_IB_TYPE_NONE, &bam_meta );

  ulong bundle_hint;
  void const * meta;
  fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( pack, 1, &bundle_hint, &meta );
  FD_TEST( candidate && candidate->txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  FD_TEST( !meta ); /* the queued initializer suppresses crank metadata */

  /* A BAM initializer replaces the stale normal initializer and is the
     only initializer admissible while BAM-only scheduling is active. */
  insert_mode_test_bundle( pack, 613UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_BAM, NULL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                             FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY,
                                             outcome.results )==1UL );
  FD_TEST( outcome.results[ 0 ].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );

  fd_pack_rebate_t rebate[ 1 ] = {{ .ib_result=1 }};
  fd_pack_rebate_cus( pack, rebate );

  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                             FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY,
                                             outcome.results )==1UL );
  FD_TEST( outcome.results[ 0 ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL ); /* Block Engine retained */

  /* The reverse transition has the same isolation: normal scheduling
     cannot admit a pending BAM initializer. */
  fd_pack_end_block( pack );
  fd_pack_clear_all( pack );

  insert_mode_test_bundle( pack, 615UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_BAM, NULL );

  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                             FD_PACK_SCHEDULE_BUNDLE, outcome.results )==0UL );

  insert_mode_test_bundle( pack, 616UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_NORMAL, NULL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                             FD_PACK_SCHEDULE_BUNDLE, outcome.results )==1UL );
  FD_TEST( outcome.results[ 0 ].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );

  fd_pack_delete( fd_pack_leave( pack ) );
}

/* As in jito-solana, BAM initializer maintenance is strict: BAM work waits
   for a BAM initializer to commit, and a failed one blocks BAM work for the
   rest of the leader slot, exactly like the normal Block Engine path. */
static void
test_bam_initializer_strict( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, 64UL, 0 );
  int const bam_full = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY;

  /* BAM work cannot proceed without an initializer in [Not Initialized]. */
  insert_mode_test_bundle( pack, 620UL, FD_TXN_M_TPU_SOURCE_BAM, FD_PACK_IB_TYPE_NONE, NULL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                    bam_full, outcome.results )==0UL );

  /* Normal bundles still require a normal initializer. */
  insert_mode_test_bundle( pack, 621UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_NONE, NULL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                    FD_PACK_SCHEDULE_BUNDLE, outcome.results )==0UL );

  insert_mode_test_bundle( pack, 623UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_BAM, NULL );

  /* A queued BAM initializer goes ahead of BAM work. */
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                    bam_full, outcome.results )==1UL );
  FD_TEST( outcome.results[ 0 ].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );

  /* [Pending] blocks until execution reports a result. */
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                    bam_full, outcome.results )==0UL );

  fd_pack_rebate_t rebate[ 1 ] = {{ .ib_result=-1 }};
  fd_pack_rebate_cus( pack, rebate );

  /* [Failed] blocks BAM and normal bundles for the rest of the slot. */
  for( ulong i=0UL; i<8UL; i++ ) {
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                      bam_full, outcome.results )==0UL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                      FD_PACK_SCHEDULE_BUNDLE, outcome.results )==0UL );
  }

  /* The next slot needs a new initializer; a successful one unblocks. */
  fd_pack_end_block( pack );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                    bam_full, outcome.results )==0UL );
  insert_mode_test_bundle( pack, 624UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_BAM, NULL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                    bam_full, outcome.results )==1UL );
  FD_TEST( outcome.results[ 0 ].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  rebate[ 0 ].ib_result = 1;
  fd_pack_rebate_cus( pack, rebate );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                    bam_full, outcome.results )==1UL );
  FD_TEST( outcome.results[ 0 ].txnp->source_tpu==FD_TXN_M_TPU_SOURCE_BAM );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );

  fd_pack_delete( fd_pack_leave( pack ) );
}

static void
insert_bam_candidate_test( fd_pack_t * pack,
                           ulong       txn_id,
                           ulong       txn_cnt,
                           uint        compute,
                           uchar       revert_on_error,
                           char const * writes,
                           char const * reads,
                           int         alt_mode ) {
  /* Deliberately cross numeric wrap in FIFO arrival order. */
  fd_txn_bam_t const bam = { .seq_id=txn_id==700UL ? UINT_MAX : 0U, .scheduler_gen=9U, .revert_on_error=revert_on_error };
  FD_TEST( !insert_test_bundle( pack, txn_id, txn_cnt, compute, txn_id==700UL ? 1.0 : 12.0, writes, reads, &bam,
                                alt_mode, FD_PACK_IB_TYPE_NONE, NULL, NULL ) );
}

static ulong
candidate_test_txn_id( fd_txn_p_t const * txnp ) {
  return fd_ulong_load_8( fd_txn_get_signatures( TXN(txnp), txnp->payload ) );
}

/* Parallel BAM singles retain the existing account lock ownership and
   atomicity flags.  Cover both static and resolved ALT conflicts. */
static void
test_bam_secondary_account_locks( void ) {
  for( uchar atomic=0U; atomic<2U; atomic++ ) {
    for( int alt=0; alt<2; alt++ ) {
      for( int kind=0; kind<5; kind++ ) {
        fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 1 );
        int writer0 = kind==1 || kind==2;
        int writer1 = kind==1 || kind==3;
        int conflict = kind>=1 && kind<=3;
        for( ulong i=0UL; i<2UL; i++ ) {
          int writer = i ? writer1 : writer0;
          insert_bam_candidate_test( pack, 700UL+i, 1UL, 2000U, atomic,
                                     (!alt && writer) ? "X" : "",
                                     (!alt && !writer && kind) ? "X" : "",
                                     alt && kind ? (writer ? 2 : 1) : 0 );
        }
        int full = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY;
        int single = FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY;
        FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, full, outcome.results )==1UL );
        FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==700UL );
        FD_TEST( !!(outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_BUNDLE)==atomic );
        FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==(ulong)!conflict );
        if( conflict ) {
          FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
          FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==1UL );
        }
        FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==701UL );
        FD_TEST( !!(outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_BUNDLE)==atomic );
        if( alt && kind ) FD_TEST( outcome.results[0].alt_accts[0].b[0]=='X' );
        /* Independent/read-sharing work completes in reverse dispatch order. */
        FD_TEST( fd_pack_microblock_complete( pack, 1UL )==1 );
        if( !conflict ) FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
        FD_TEST( !fd_pack_avail_txn_cnt( pack ) );
        FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
        fd_pack_delete( fd_pack_leave( pack ) );
      }
    }
  }
}

static void
test_bam_secondary_fee_payer_and_nonce_locks( void ) {
  for( int nonce=0; nonce<2; nonce++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 1 );
    fd_txn_e_t * slots[1];
    fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, 1UL );
    if( nonce ) make_nonce_transaction1( bundle[0]->txnp, 700UL, 5.0, 5U, 0U, 'b' );
    else        make_transaction1( bundle[0]->txnp, 700UL, 2000U, 32U, 5.0, "", "", NULL, NULL );
    bundle[0]->txnp->source_tpu          = FD_TXN_M_TPU_SOURCE_BAM;
    bundle[0]->bam = (fd_txn_bam_t){ .seq_id=1U, .revert_on_error=1 };
    fd_acct_addr_t payer = fd_txn_get_acct_addrs( TXN(bundle[0]->txnp), bundle[0]->txnp->payload )[0];
    ulong deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, FD_PACK_IB_TYPE_NONE,
                                         NULL, &deleted )>=0 );
    bundle = fd_pack_insert_bundle_init( pack, slots, 1UL );
    /* Account 5 of the nonce fixture is 'h'; the ordinary successor must
       wait for the nonce writer just as it waits for a common fee payer. */
    make_transaction1( bundle[0]->txnp, 701UL, 2000U, 32U, 10.0, nonce ? "h" : "", "", NULL, NULL );
    if( !nonce ) fd_memcpy( bundle[0]->txnp->payload+TXN(bundle[0]->txnp)->acct_addr_off, &payer, sizeof(payer) );
    bundle[0]->txnp->source_tpu    = FD_TXN_M_TPU_SOURCE_BAM;
    bundle[0]->bam = (fd_txn_bam_t){ .seq_id=2U };
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, FD_PACK_IB_TYPE_NONE,
                                         NULL, &deleted )>=0 );
    FD_TEST( !deleted );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                     FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==1UL );
    FD_TEST( !(outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_DURABLE_NONCE) ); /* the bank checks BAM nonces */
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL,
                                     FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==0UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL,
                                     FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==1UL );
    FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==701UL );
    FD_TEST( fd_pack_microblock_complete( pack, 1UL )==1 );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

/* Ineligibility is not capacity deferral: repeated secondary attempts cannot
   select a higher-reward successor while an older multi waits for worker 0. */
static void
test_bam_secondary_fifo_head( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 1 );
  insert_bam_candidate_test( pack, 700UL, 2UL, 2000U, 1U, "X", "", 0 );
  insert_bam_candidate_test( pack, 702UL, 1UL, 2000U, 0U, "X", "", 0 );
  int full = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY;
  int single = FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY;
  for( ulong i=0UL; i<128UL; i++ ) {
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==0UL );
    ulong hint;
    fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL );
    FD_TEST( candidate && candidate_test_txn_id( candidate->txnp )==700UL );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==3UL );
    FD_TEST( !fd_pack_current_block_cost( pack ) );
  }
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, full, outcome.results )==2UL );
  FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==700UL );
  FD_TEST( candidate_test_txn_id( outcome.results[1].txnp )==701UL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==0UL );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==1UL );
  FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==702UL );
  FD_TEST( fd_pack_microblock_complete( pack, 1UL )==1 );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Schedules 1M CU transactions on worker 0 until another no longer fits
   the block, and returns the cost of one.  The last one's microblock
   stays outstanding unless complete_last. */
static ulong
fill_block_capacity( fd_pack_t * pack,
                     int         complete_last ) {
  for( ulong i=0UL;; i++ ) {
    ulong cost;
    ulong deleted;
    fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
    make_transaction1( txn->txnp, i, 1000000U, 32U, 5.0, "", "", NULL, &cost );
    FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &deleted )>=0 );
    FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                               FD_PACK_SCHEDULE_TXN, outcome.results )==1UL );
    int full = FD_PACK_TEST_MAX_COST_PER_BLOCK-fd_pack_current_block_cost( pack )<cost;
    if( !full || complete_last ) FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
    if( full ) return cost;
  }
}

/* A worker never reports its last reservation.  Full-permission BAM capacity
   failures still defer the head and eventually allow a smaller successor. */
static void
test_bam_secondary_capacity_deferral( void ) {
  for( int restricted=0; restricted<2; restricted++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 1 );
    ulong filler_cost = fill_block_capacity( pack, 0 );
    ulong cost_before = fd_pack_current_block_cost( pack );
    insert_bam_candidate_test( pack, 700UL, 1UL, 1400000U, 1U, "X", "", 0 );
    insert_bam_candidate_test( pack, 701UL, 1UL, 2000U, 0U, "X", "", 0 );
    int flags = FD_PACK_SCHEDULE_BAM_ONLY | (restricted ? FD_PACK_SCHEDULE_BAM_SINGLE : FD_PACK_SCHEDULE_BUNDLE);
    if( !restricted ) FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
    int successor_dispatched = 0;
    for( ulong i=0UL; i<128UL; i++ ) {
      ulong count = schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                            restricted ? 1UL : 0UL, flags, outcome.results );
      if( count ) {
        FD_TEST( !restricted && count==1UL && !successor_dispatched );
        FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==701UL );
        successor_dispatched = 1;
        FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
      }
    }
    FD_TEST( successor_dispatched==!restricted );
    if( restricted ) {
      FD_TEST( fd_pack_current_block_cost( pack )==cost_before );
      FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
    }
    fd_pack_rebate_t rebate = { .total_cost_rebate=filler_cost };
    fd_pack_rebate_cus( pack, &rebate );
    ulong count = schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL,
                                          FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results );
    FD_TEST( count==(ulong)restricted );
    if( restricted ) {
      FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==700UL );
      FD_TEST( fd_pack_microblock_complete( pack, 1UL )==1 );
    } else {
      /* A rebate must not restore the deferred writer behind its successor. */
      FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL );
      fd_pack_end_block( pack );
      fd_pack_set_initializer_bundles_ready( pack );
      FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL,
                                       FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==1UL );
      FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==700UL );
      FD_TEST( fd_pack_microblock_complete( pack, 1UL )==1 );
    }
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

/* Spends account X's write budget until a 1.4M CU writer of X no longer
   fits. */
static void
fill_write_cost_x( fd_pack_t * pack,
                   ulong       first_id,
                   ulong       expires_at ) {
  ulong written_cost = 0UL;
  for( ulong i=0UL;; i++ ) {
    fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
    ulong cost, deleted;
    make_transaction1( txn->txnp, first_id+i, 1000000U, 32U, 5.0, "X", "", NULL, &cost );
    FD_TEST( fd_pack_insert_txn_fini( pack, txn, expires_at, &deleted )>=0 );
    FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                              0UL, FD_PACK_SCHEDULE_TXN, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
    written_cost += cost;
    if( FD_PACK_TEST_MAX_WRITE_COST_PER_ACCT-written_cost<1400000UL ) return;
  }
}

/* Inserts a BAM batch (or, with !bam, a Block Engine bundle) with
   insert_test_bundle's alt and 'R' forms. */
static void
insert_lookahead_batch( fd_pack_t * pack,
                        ulong id, ulong cnt, char const * writes, char const * reads,
                        int alt, int bam ) {
  fd_txn_bam_t const fields = { .seq_id=(uint)id, .scheduler_gen=1U };
  FD_TEST( !insert_test_bundle( pack, id, cnt, 1000U, 5.0, writes, reads, bam ? &fields : NULL, alt,
                                FD_PACK_IB_TYPE_NONE, &id, NULL ) );
}

/* Inserts BAM single id writing writes, paid by transaction payer_id's
   fee payer (account 0), as a searcher reusing one payer. */
static void
insert_lookahead_payer_batch( fd_pack_t *  pack,
                              ulong        id,
                              ulong        payer_id,
                              char const * writes ) {
  fd_txn_p_t payer[1];
  make_transaction1( payer, payer_id, 1000U, 32U, 5.0, "", "", NULL, NULL );
  fd_txn_e_t * slots[1];
  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, 1UL );
  make_transaction1( bundle[0]->txnp, id, 1000U, 32U, 5.0, writes, "", NULL, NULL );
  fd_memcpy( bundle[0]->txnp->payload+TXN(bundle[0]->txnp)->acct_addr_off,
             fd_txn_get_acct_addrs( TXN(payer), payer->payload ), sizeof(fd_acct_addr_t) );
  bundle[0]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
  bundle[0]->bam = (fd_txn_bam_t){ .seq_id=(uint)id, .scheduler_gen=1U };
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, FD_PACK_IB_TYPE_NONE, &id, &deleted )>=0 );
  FD_TEST( !deleted );
}

typedef struct {
  ulong barrier_id;
  ulong multi_id;
  ulong multi_cnt;
  ulong * calls;
} test_lookahead_ready_t;

static int
test_lookahead_ready( void const * ctx, fd_txn_e_t const * candidate, ulong txn_cnt ) {
  test_lookahead_ready_t const * r = ctx;
  if( r->calls ) (*r->calls)++;
  ulong id = candidate_test_txn_id( candidate->txnp );
  return id!=r->barrier_id && txn_cnt==(id==r->multi_id ? r->multi_cnt : 1UL);
}

/* Leaves transaction 900, writing writes and reading reads, in flight on
   worker 0. */
static void
insert_live_writer( fd_pack_t *  pack,
                    char const * writes,
                    char const * reads ) {
  fd_txn_e_t * live = fd_pack_insert_txn_init( pack );
  make_transaction1( live->txnp, 900UL, 1000U, 32U, 12.0, writes, reads, NULL, NULL );
  ulong deleted;
  FD_TEST( fd_pack_insert_txn_fini( pack, live, 1000UL, &deleted )>=0 );
  FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                             0UL, FD_PACK_SCHEDULE_TXN, outcome.results )==1UL );
}

/* Use every bit in the finite conflict accelerator, so dependencies added
   afterward must be resolved from exact static/ALT addresses. */
static void
fill_lookahead_bitsets( fd_pack_t * pack ) {
  for( ulong k=0UL; k<FD_PACK_BITSET_MAX; k++ ) for( ulong j=0UL; j<2UL; j++ ) {
    fd_txn_e_t * slot = fd_pack_insert_txn_init( pack );
    make_transaction1( slot->txnp, 10000UL+2UL*k+j, 1000U, 32U, 5.0, "A", "", NULL, NULL );
    uchar * key = slot->txnp->payload+TXN(slot->txnp)->acct_addr_off+32UL;
    fd_memset( key, 0xcc, 32UL );
    fd_memcpy( key, &k, sizeof(k) );
    ulong deleted;
    FD_TEST( fd_pack_insert_txn_fini( pack, slot, 1000UL, &deleted )>=0 );
  }
}

static void
test_bam_conflict_lookahead( void ) {
  /* Independent work; transitive X->XY->Y; shared reads; ALT; exhausted
     bitsets; reserved System; future predecessor; secondary permission;
     invalidated hint; released conflict; bad group count; a queued
     initializer barrier; and a conflicting successor. */
  for( int kind=0; kind<13; kind++ ) {
    fd_pack_t * pack = init_all_with_meta( 2048UL, 2UL, 1UL, sizeof(ulong), 1 );
    if( kind==4 ) fill_lookahead_bitsets( pack );
    insert_live_writer( pack, kind==2 ? "A" : "X", "" );
    if( kind==2 ) {
      insert_lookahead_batch( pack, 700UL, 1UL, "A", "X", 0, 1 );
      insert_lookahead_batch( pack, 701UL, 1UL, "Y", "X", 0, 1 );
    } else {
      insert_lookahead_batch( pack, 700UL, 1UL, kind==3 ? "" : kind==5 ? "RX" : "X", "", kind==3 ? 2 : 0, 1 );
      if( kind==1 || kind==4 ) {
        insert_lookahead_batch( pack, 701UL, 1UL, "XY", "", 0, 1 );
        insert_lookahead_batch( pack, 702UL, 1UL, "Y", "", 0, 1 );
        insert_lookahead_batch( pack, 703UL, 1UL, "Z", "", 0, 1 );
      } else {
        insert_lookahead_batch( pack, 705UL, kind==7 ? 2UL : 1UL, kind==5 ? "RY" : kind==12 ? "X" : "Y", "", 0, 1 );
        if( kind==7 ) {
          insert_lookahead_batch( pack, 707UL, 1UL, "Y", "", 0, 1 ); /* Depends on worker-ineligible batch. */
          insert_lookahead_batch( pack, 708UL, 1UL, "Z", "", 0, 1 );
        }
      }
    }
    if( kind==11 ) {
      fd_txn_e_t * slots[1];
      fd_txn_e_t * const * ib = fd_pack_insert_bundle_init( pack, slots, 1UL );
      make_transaction1( ib[0]->txnp, 799UL, 1000U, 32U, 5.0, "X", "", NULL, NULL );
      ulong deleted;
      FD_TEST( fd_pack_insert_bundle_fini( pack, ib, 1UL, 1000UL, FD_PACK_IB_TYPE_BAM, NULL, &deleted )>=0 );
    }
    int flags = FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BUNDLE;
    ulong calls = 0UL;
    test_lookahead_ready_t ready = { .barrier_id=kind==6 ? 705UL : ULONG_MAX,
                                     .multi_id=kind==7 ? 705UL : 700UL,
                                     .multi_cnt=kind==7 ? 2UL : 1UL,
                                     .calls=&calls };
    ulong empty0 = FD_MCNT_GET( PACK, BAM_LOOKAHEAD_MISS );
    /* The unhinted API and a hinted call without a readiness callback
       still cannot bypass the blocked head. */
    FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                               1UL, flags | FD_PACK_SCHEDULE_BAM_READY, outcome.results ) );
    FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                      1UL, flags, outcome.results ) );
    ulong hint;
    FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
    if( kind==7 ) flags = FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BAM_SINGLE;
    if( kind==8 ) { fd_pack_rebate_t rebate = {0}; fd_pack_rebate_cus( pack, &rebate ); }
    if( kind==9 ) {
      FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
      FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
    }
    if( kind==10 ) ready.multi_cnt = 2UL; /* incomplete sidecar identity */
    ulong scheduled = fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                          1UL, flags | FD_PACK_SCHEDULE_BAM_READY, hint, test_lookahead_ready, &ready, outcome.results );
    FD_TEST( FD_MCNT_GET( PACK, BAM_LOOKAHEAD_MISS )-empty0==(ulong)( kind==6 || kind>=10 ) ); /* only failed scans */
    if( kind==6 || (kind>=8 && kind!=9) ) {
      FD_TEST( !scheduled );
      if( kind==8 ) FD_TEST( !calls );
    } else {
      ulong expected = (kind==1 || kind==4) ? 703UL : kind==7 ? 708UL : kind==2 ? 701UL : kind==9 ? 700UL : 705UL;
      FD_TEST( scheduled==1UL && candidate_test_txn_id( outcome.results[0].txnp )==expected );
      if( kind==9 ) FD_TEST( !calls ); /* Released head dispatches without a scan. */
      else FD_TEST( calls>=2UL );
      FD_TEST( fd_pack_microblock_complete( pack, 1UL ) );
    }
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }

  /* Capacity failure provides no lookahead authorization, even if later
     batches are independent and smaller. */
  fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, sizeof(ulong), 1 );
  fill_block_capacity( pack, 1 );
  insert_bam_candidate_test( pack, 700UL, 1UL, 1400000U, 1U, "X", "", 0 );
  insert_lookahead_batch( pack, 705UL, 1UL, "Y", "", 0, 1 );
  int flags = FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_READY;
  ulong calls = 0UL;
  test_lookahead_ready_t ready = { .barrier_id=ULONG_MAX, .multi_id=ULONG_MAX, .multi_cnt=1UL, .calls=&calls };
  ulong hint;
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
  FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
              1UL, flags, hint, test_lookahead_ready, &ready, outcome.results ) );
  FD_TEST( !calls );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* A scan examines at most FD_PACK_BAM_LOOKAHEAD_TXN_MAX transactions,
   the blocked head included, and never enters a batch it cannot finish.
   Kinds: a single successor that is the last transaction examined, one
   past it, a two-transaction successor ending at the bound, and one
   straddling it; then the first two behind a five-transaction head. */
static void
test_bam_lookahead_depth( void ) {
  for( ulong kind=0UL; kind<6UL; kind++ ) {
    ulong head_cnt  = kind>=4UL ? FD_PACK_MAX_TXN_PER_BUNDLE : 1UL;
    ulong succ_cnt  = (kind==2UL || kind==3UL) ? 2UL : 1UL;
    ulong chain_cnt = FD_PACK_BAM_LOOKAHEAD_TXN_MAX-head_cnt-succ_cnt+(kind&1UL);
    fd_pack_t * pack = init_all_with_meta( 2048UL, 2UL, 1UL, sizeof(ulong), 1 );
    insert_live_writer( pack, "X", "" );
    insert_lookahead_batch( pack, 700UL, head_cnt, "X", "", 0, 1 );
    for( ulong j=0UL; j<chain_cnt; j++ ) insert_lookahead_batch( pack, 710UL+j, 1UL, "X", "", 0, 1 );
    insert_lookahead_batch( pack, 800UL, succ_cnt, "Y", "", 0, 1 );

    int flags = FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_READY;
    ulong calls = 0UL;
    test_lookahead_ready_t ready = { .barrier_id=ULONG_MAX,
                                     .multi_id=head_cnt>1UL ? 700UL : 800UL,
                                     .multi_cnt=head_cnt>1UL ? head_cnt : succ_cnt,
                                     .calls=&calls };
    ulong miss0 = FD_MCNT_GET( PACK, BAM_LOOKAHEAD_MISS );
    /* The unhinted API and a hinted call without a readiness callback
       still cannot bypass the blocked head. */
    FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                               1UL, flags, outcome.results ) );
    FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                      1UL, flags, outcome.results ) );
    ulong hint;
    FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
    ulong scheduled = fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                          1UL, flags, hint, test_lookahead_ready, &ready, outcome.results );
    /* Every group entered in full, the head included, is checked for
       readiness. */
    FD_TEST( calls==FD_PACK_BAM_LOOKAHEAD_TXN_MAX+2UL-head_cnt-succ_cnt );
    FD_TEST( FD_MCNT_GET( PACK, BAM_LOOKAHEAD_MISS )-miss0==(kind&1UL) );
    if( kind&1UL ) {
      FD_TEST( !scheduled );
    } else {
      FD_TEST( scheduled==succ_cnt && candidate_test_txn_id( outcome.results[0].txnp )==800UL );
      FD_TEST( fd_pack_microblock_complete( pack, 1UL ) );
    }
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

static void
test_bam_lookahead_permissions( void ) {
  struct permission_case {
    char const * name;
    char const * head_writes;
    char const * head_reads;
    char const * successor_writes;
    char const * successor_reads;
    int head_alt;
    int successor_alt;
    int live_reads_q;
    int extra_successor;
    int be_barrier;
    ulong successor_payer; /* the successor pays with this txn's fee payer, or 0 */
    ulong expected;
  } const cases[11] = {
    { "head_write_successor_read",  "AX", "",  "Y",  "X", 0, 0, 0, 0, 0, 0UL,   0UL   },
    { "head_read_successor_write",  "A",  "X", "XY", "",  0, 0, 0, 0, 0, 0UL,   0UL   },
    { "head_write_successor_write", "AX", "",  "X",  "",  0, 0, 0, 0, 0, 0UL,   0UL   },
    { "head_alt_write",            "A",  "",  "Y",  "X", 2, 0, 0, 0, 0, 0UL,   0UL   },
    { "successor_alt_write",       "A",  "X", "Y",  "",  0, 2, 0, 0, 0, 0UL,   0UL   },
    { "successor_alt_read",        "AX", "",  "Y",  "",  0, 1, 0, 0, 0, 0UL,   0UL   },
    { "shared_alt_read",           "A",  "X", "Y",  "",  0, 1, 0, 0, 0, 0UL,   705UL },
    { "inflight_read_barrier",     "A",  "",  "Q",  "",  0, 0, 1, 1, 0, 0UL,   706UL },
    { "block_engine_barrier",      "A",  "",  "Z",  "",  0, 0, 0, 0, 1, 0UL,   0UL   },
    { "head_fee_payer",            "A",  "",  "Y",  "",  0, 0, 0, 0, 0, 700UL, 0UL   },
    { "inflight_fee_payer",        "A",  "",  "Y",  "",  0, 0, 0, 1, 0, 900UL, 706UL },
  };
  for( ulong kind=0UL; kind<11UL; kind++ ) for( int worker=0; worker<2; worker++ ) {
    struct permission_case const * c = &cases[kind];
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 1UL, sizeof(ulong), 1 );
    insert_live_writer( pack, "A", c->live_reads_q ? "Q" : "" );
    insert_lookahead_batch( pack, 700UL, 1UL, c->head_writes, c->head_reads, c->head_alt, 1 );
    if( c->be_barrier ) insert_lookahead_batch( pack, 704UL, 1UL, "Y", "", 0, 0 );
    if( c->successor_payer ) insert_lookahead_payer_batch( pack, 705UL, c->successor_payer, c->successor_writes );
    else                     insert_lookahead_batch( pack, 705UL, 1UL, c->successor_writes, c->successor_reads, c->successor_alt, 1 );
    if( c->extra_successor ) insert_lookahead_batch( pack, 706UL, 1UL, "Z", "", 0, 1 );
    int flags = FD_PACK_SCHEDULE_BAM_ONLY | (worker ? FD_PACK_SCHEDULE_BAM_SINGLE : FD_PACK_SCHEDULE_BUNDLE) |
                FD_PACK_SCHEDULE_BAM_READY;
    test_lookahead_ready_t ready = { .barrier_id=ULONG_MAX, .multi_id=700UL,
                                     .multi_cnt=1UL, .calls=NULL };
    ulong hint;
    FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
    ulong scheduled = fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, flags, hint, test_lookahead_ready, &ready, outcome.results );
    ulong got = scheduled ? candidate_test_txn_id( outcome.results[0].txnp ) : 0UL;
    if( got!=c->expected ) FD_LOG_ERR(( "lookahead permission %s worker=%d got=%lu expected=%lu",
                                       c->name, worker, got, c->expected ));
    if( scheduled ) FD_TEST( fd_pack_microblock_complete( pack, 1UL ) );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

/* The exact predecessor index resolves keys that share one of its 512
   buckets by comparing them.  With 4*56 head and 56 successor ALT
   writers, some pair shares a bucket under any seed (no-collision odds
   below 1e-11), and the independent successor must still be selected. */
static void
test_bam_lookahead_bucket_collision( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 1UL, sizeof(ulong), 1 );
  insert_live_writer( pack, "A", "" );
  insert_lookahead_batch( pack, 700UL, 4UL, "A", "", 3, 1 ); /* blocked by the live writer of A */
  insert_lookahead_batch( pack, 705UL, 1UL, "Y", "", 3, 1 );
  test_lookahead_ready_t ready = { .barrier_id=ULONG_MAX, .multi_id=700UL, .multi_cnt=4UL, .calls=NULL };
  ulong hint;
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
  FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL,
             FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_READY, hint,
             test_lookahead_ready, &ready, outcome.results )==1UL );
  FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==705UL );
  FD_TEST( fd_pack_microblock_complete( pack, 1UL ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Members alternate widely differing costs. */
static void
insert_ordinal_test_bundle_capture( fd_pack_t * pack, ulong id, ulong cnt, int bam, int initializer,
                                    char const * writes, fd_ed25519_sig_t * sigs ) {
  fd_txn_bam_t const fields = { .seq_id=(uint)id, .scheduler_gen=1U };
  FD_TEST( !insert_test_bundle( pack, id, cnt, 0U, 5.0, writes, "", bam ? &fields : NULL, 0, initializer, &id, sigs ) );
}

static void
insert_ordinal_test_bundle( fd_pack_t * pack, ulong id, ulong cnt, int bam, int initializer, char const * writes ) {
  insert_ordinal_test_bundle_capture( pack, id, cnt, bam, initializer, writes, NULL );
}

/* Inserts and deletes count BAM (or Block Engine) singles. */
static void
churn_bundle_ordinals( fd_pack_t * pack, ulong count, int bam ) {
  fd_txn_p_t churn[1];
  make_transaction1( churn, 900UL, 1000U, 32U, 5.0, "", "", NULL, NULL );
  churn->source_tpu = bam ? FD_TXN_M_TPU_SOURCE_BAM : FD_TXN_M_TPU_SOURCE_BUNDLE;
  fd_ed25519_sig_t sig;
  fd_memcpy( sig, fd_txn_get_signatures( TXN(churn), churn->payload ), sizeof(sig) );
  for( ulong i=0UL; i<count; i++ ) {
    fd_txn_e_t * slots[1];
    fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, 1UL );
    *bundle[0]->txnp = *churn;
    if( bam ) bundle[0]->bam = (fd_txn_bam_t){ .seq_id=900U, .scheduler_gen=1U };
    ulong deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 1000UL, FD_PACK_IB_TYPE_NONE,
                                         NULL, &deleted )>=0 );
    FD_TEST( !deleted );
    if( bam ) FD_TEST( fd_pack_delete_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)&sig,
                                                  900U, 1U )==1UL );
    else      FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)(void const *)&sig )==1UL );
  }
}

/* A retained five-member batch plus one reused ordinal used to exceed the
   scheduler/deleter's bounded scratch.  Cross the real insertion counter
   through the public API, keeping original BAM/BE identities and metadata. */
static void
test_bundle_ordinal_rebase( void ) {
  for( int mode=0; mode<4; mode++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, sizeof(ulong), 1 );
    if( mode==3 ) fill_write_cost_x( pack, 10000UL, 1000UL );
    if( mode==1 || mode==2 ) {
      insert_ordinal_test_bundle( pack, 600UL, 1UL, 0, FD_PACK_IB_TYPE_BAM, "" );
    }
    if( mode==2 ) {
      FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==1UL );
      FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
    }
    insert_ordinal_test_bundle( pack, 700UL, 5UL, 1, FD_PACK_IB_TYPE_NONE, mode==3 ? "X" : "" );
    insert_ordinal_test_bundle( pack, 800UL, 2UL, 0, FD_PACK_IB_TYPE_NONE, "" );
    if( mode==3 ) {
      for( ulong i=0UL; i<FD_PACK_BUNDLE_SKIP_CNT; i++ )
        FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                   FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results ) );
    }

    for( ulong round=0UL; round<(mode==0 ? 2UL : 1UL); round++ ) {
      churn_bundle_ordinals( pack, BUNDLE_ORDINAL_LIMIT, 1 );
      FD_TEST( fd_pack_avail_txn_cnt( pack )==(mode==1 ? 8UL : 7UL) );
      FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
      ulong hint;
      void const * meta;
      fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, 1, &hint, &meta );
      if( mode==3 ) FD_TEST( !head ); /* rebase must not reset deferral */
      else {
        FD_TEST( head && candidate_test_txn_id( head->txnp )==(mode==1 ? 600UL : 700UL) );
        if( mode==1 || mode==2 ) FD_TEST( !meta ); /* queued/Pending initializer */
        else FD_TEST( meta && *(ulong const *)meta==700UL );
      }
    }
    if( mode==1 ) {
      FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results )==1UL );
      FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==600UL );
      FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
    }
    if( mode==1 || mode==2 ) {
      FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                 FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY, outcome.results ) );
      fd_pack_rebate_t rebate = { .ib_result=1 };
      fd_pack_rebate_cus( pack, &rebate );
    }
    if( mode==3 ) { fd_pack_end_block( pack ); fd_pack_set_initializer_bundles_ready( pack ); }
    for( ulong group=0UL; group<2UL; group++ ) {
      ulong hint;
      void const * meta;
      fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, 0, &hint, &meta );
      ulong id = group ? 800UL : 700UL;
      FD_TEST( head && candidate_test_txn_id( head->txnp )==id && meta && *(ulong const *)meta==id );
      ulong cnt = group ? 2UL : 5UL;
      FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                0UL, FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_READY, hint, NULL, NULL, outcome.results )==cnt );
      for( ulong j=0UL; j<cnt; j++ ) FD_TEST( candidate_test_txn_id( outcome.results[j].txnp )==id+j );
      FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
    }
    FD_TEST( !fd_pack_avail_txn_cnt( pack ) && !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

static void
test_bundle_ordinal_rebase_group_boundaries( void ) {
  enum { ORDINAL_LIMIT = (int)BUNDLE_ORDINAL_LIMIT };
  fd_pack_t * pack = init_all_with_meta( 128UL, 2UL, 8UL, sizeof(ulong), 1 );
  for( ulong group=0UL; group<12UL; group++ )
    insert_ordinal_test_bundle( pack, 1000UL+10UL*group, group%5UL+1UL,
                                (int)(group&1UL), FD_PACK_IB_TYPE_NONE, "" );
  /* Relative ordinal is now 13.  Place two retained groups at N-1 and N,
     then make the next insert rebase them with every earlier group. */
  churn_bundle_ordinals( pack, ORDINAL_LIMIT-14UL, 1 );
  insert_ordinal_test_bundle( pack, 2000UL, 4UL, 1, FD_PACK_IB_TYPE_NONE, "" );
  fd_ed25519_sig_t member_sigs[ 5 ];
  insert_ordinal_test_bundle_capture( pack, 2010UL, 5UL, 0, FD_PACK_IB_TYPE_NONE, "", member_sigs );
  insert_ordinal_test_bundle( pack, 2020UL, 1UL, 1, FD_PACK_IB_TYPE_NONE, "" );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)(void const *)&member_sigs[ 1 ] )==5UL );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  for( ulong group=0UL; group<14UL; group++ ) {
    ulong id  = group<12UL ? 1000UL+10UL*group : group==12UL ? 2000UL : 2020UL;
    ulong cnt = group<12UL ? group%5UL+1UL      : group==12UL ? 4UL    : 1UL;
    ulong hint;
    void const * meta;
    fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, 0, &hint, &meta );
    FD_TEST( head && candidate_test_txn_id( head->txnp )==id && meta && *(ulong const *)meta==id );
    FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_READY,
              hint, NULL, NULL, outcome.results )==cnt );
    for( ulong i=0UL; i<cnt; i++ ) FD_TEST( candidate_test_txn_id( outcome.results[i].txnp )==id+i );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
  }
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) && !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* The Block Engine form of the above, on a pack that BAM enabled, whether
   explicitly or by holding BAM work: enabling BAM keeps upstream's
   renumbering.  Once BUNDLE_N bundles were inserted
   while one stayed pending, pack renumbers the pending groups instead of
   restarting the ordinal, which would give a later Block Engine bundle
   the retained one's ordinal and make the unhinted scheduler run both as
   one group.  Block Engine bundles keep FIFO order and their own
   boundaries. */
static void
test_bundle_ordinal_rebase_block_engine_with_bam( int explicit_enable ) {
  enum { ORDINAL_LIMIT = (int)BUNDLE_ORDINAL_LIMIT };
  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, sizeof(ulong), 1 );
  FD_TEST( !fd_pack_bam_enabled( pack ) );
  fd_ed25519_sig_t sig[ 1 ];
  if( explicit_enable ) fd_pack_bam_enable( pack );
  else {
    insert_ordinal_test_bundle_capture( pack, 3900UL, 1UL, 1, FD_PACK_IB_TYPE_NONE, "", sig );
    FD_TEST( fd_pack_delete_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)sig, 3900U, 1U )==1UL );
  }
  FD_TEST( fd_pack_bam_enabled( pack ) );
  /* Retain a two-transaction bundle at relative ordinal 2. */
  insert_ordinal_test_bundle_capture( pack, 4000UL, 1UL, 0, FD_PACK_IB_TYPE_NONE, "", sig );
  insert_ordinal_test_bundle( pack, 4010UL, 2UL, 0, FD_PACK_IB_TYPE_NONE, "" );
  FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)(void const *)sig )==1UL );
  churn_bundle_ordinals( pack, ORDINAL_LIMIT-2UL, 0 );
  /* A restarted ordinal would give these 1 and 2. */
  insert_ordinal_test_bundle( pack, 4020UL, 1UL, 0, FD_PACK_IB_TYPE_NONE, "" );
  insert_ordinal_test_bundle( pack, 4030UL, 4UL, 0, FD_PACK_IB_TYPE_NONE, "" );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==7UL );

  ulong const id [ 3 ] = { 4010UL, 4020UL, 4030UL };
  ulong const cnt[ 3 ] = { 2UL,    1UL,    4UL    };
  for( ulong b=0UL; b<3UL; b++ ) {
    FD_TEST( schedule_bundle( pack, 0UL )==cnt[ b ] );
    for( ulong j=0UL; j<cnt[ b ]; j++ ) FD_TEST( candidate_test_txn_id( outcome.results[ j ].txnp )==id[ b ]+j );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
  }
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) && !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* A pack that never held BAM work renumbers the same way: past BUNDLE_N
   the retained bundle stays ahead of the younger one. */
static void
test_bundle_ordinal_renumber_without_bam( void ) {
  enum { ORDINAL_LIMIT = (int)BUNDLE_ORDINAL_LIMIT };
  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, sizeof(ulong), 1 );
  fd_ed25519_sig_t sig[ 2 ];
  insert_ordinal_test_bundle_capture( pack, 4100UL, 1UL, 0, FD_PACK_IB_TYPE_NONE, "", sig+0 );
  insert_ordinal_test_bundle_capture( pack, 4110UL, 1UL, 0, FD_PACK_IB_TYPE_NONE, "", sig+1 );
  insert_ordinal_test_bundle( pack, 4120UL, 2UL, 0, FD_PACK_IB_TYPE_NONE, "" );
  for( ulong i=0UL; i<2UL; i++ ) FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)(void const *)(sig+i) )==1UL );
  churn_bundle_ordinals( pack, ORDINAL_LIMIT-3UL, 0 );
  insert_ordinal_test_bundle( pack, 4130UL, 1UL, 0, FD_PACK_IB_TYPE_NONE, "" );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==3UL );

  ulong const id [ 2 ] = { 4120UL, 4130UL };
  ulong const cnt[ 2 ] = { 2UL,    1UL    };
  for( ulong b=0UL; b<2UL; b++ ) {
    FD_TEST( schedule_bundle( pack, 0UL )==cnt[ b ] );
    for( ulong j=0UL; j<cnt[ b ]; j++ ) FD_TEST( candidate_test_txn_id( outcome.results[ j ].txnp )==id[ b ]+j );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
  }
  FD_TEST( !fd_pack_avail_txn_cnt( pack ) && !fd_pack_verify( pack, pack_verify_scratch ) );
  FD_TEST( !fd_pack_bam_enabled( pack ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* The first BAM bundle past BUNDLE_N rebases before taking its ordinal, so
   it does not jump ahead of the retained Block Engine bundle. */
static void
test_bundle_ordinal_rebase_first_bam_insert( void ) {
  enum { ORDINAL_LIMIT = (int)BUNDLE_ORDINAL_LIMIT };
  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, sizeof(ulong), 1 );
  insert_ordinal_test_bundle( pack, 4200UL, 2UL, 0, FD_PACK_IB_TYPE_NONE, "" );
  churn_bundle_ordinals( pack, ORDINAL_LIMIT-1UL, 0 );
  FD_TEST( !fd_pack_bam_enabled( pack ) );
  insert_ordinal_test_bundle( pack, 4300UL, 1UL, 1, FD_PACK_IB_TYPE_NONE, "" );
  FD_TEST( fd_pack_bam_enabled( pack ) );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==3UL );

  ulong hint;
  fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, 0, &hint, NULL );
  FD_TEST( head && candidate_test_txn_id( head->txnp )==4200UL );
  FD_TEST( schedule_bundle( pack, 0UL )==2UL );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL ) );
  head = fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL );
  FD_TEST( head && candidate_test_txn_id( head->txnp )==4300UL );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

static void
test_bundle_ordinal_rebase_initializer_replacement( void ) {
  enum { ORDINAL_LIMIT = (int)BUNDLE_ORDINAL_LIMIT };
  for( int with_group=0; with_group<2; with_group++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, sizeof(ulong), 1 );
    insert_ordinal_test_bundle( pack, 3000UL, 3UL, 1, FD_PACK_IB_TYPE_BAM, "" );
    if( with_group ) insert_ordinal_test_bundle( pack, 3200UL, 2UL, 0, FD_PACK_IB_TYPE_NONE, "" );
    /* Alone, the initializer is rebased by the last churn and must keep
       ordinal zero to be replaced; with a group, the replacement rebases. */
    churn_bundle_ordinals( pack, with_group ? ORDINAL_LIMIT-1UL : ORDINAL_LIMIT+1UL, 1 );

    fd_ed25519_sig_t ib_sigs[ 3 ];
    ulong id = 3100UL;
    fd_txn_bam_t const fields = { .seq_id=3100U };
    FD_TEST( insert_test_bundle( pack, id, 3UL, 0U, 5.0, "", "", &fields, 0, FD_PACK_IB_TYPE_BAM, &id, ib_sigs )==3UL );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    ulong hint;
    fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL );
    FD_TEST( head && candidate_test_txn_id( head->txnp )==3100UL );
    FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)(void const *)&ib_sigs[ 0 ] )==3UL );
    if( with_group ) {
      void const * meta;
      head = fd_pack_peek_bundle_candidate( pack, 0, &hint, &meta );
      FD_TEST( head && candidate_test_txn_id( head->txnp )==3200UL && meta && *(ulong const *)meta==3200UL );
    }
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

/* A deferred initializer still heads the bundle queue, so crank metadata
   is never offered for a later bundle (its tip configuration would be
   stale), in either scheduling mode. */
static void
test_deferred_initializer_suppresses_meta( void ) {
  for( int bam=0; bam<2; bam++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, sizeof(ulong), 0 );
    fill_write_cost_x( pack, 10000UL, 1000UL );
    insert_ordinal_test_bundle( pack, 600UL, 1UL, bam, bam ? FD_PACK_IB_TYPE_BAM : FD_PACK_IB_TYPE_NORMAL, "X" );
    for( ulong i=0UL; i<bundle_skip_cnt( pack ); i++ )
      FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                 FD_PACK_SCHEDULE_BUNDLE | (bam ? FD_PACK_SCHEDULE_BAM_ONLY : 0), outcome.results ) );
    insert_ordinal_test_bundle( pack, 700UL, 1UL, bam, FD_PACK_IB_TYPE_NONE, "" );
    ulong hint;
    void const * meta = &outcome;
    fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, bam, &hint, &meta );
    FD_TEST( head && candidate_test_txn_id( head->txnp )==700UL ); /* the initializer is deferred */
    FD_TEST( !meta && !fd_pack_peek_bundle_meta( pack ) );

    /* Replacing the deferred initializer resets the scan head to it. */
    fd_txn_bam_t const fields = { .seq_id=800U, .scheduler_gen=1U };
    ulong id = 800UL;
    FD_TEST( insert_test_bundle( pack, id, 1UL, 0U, 5.0, "", "", bam ? &fields : NULL, 0,
                                 bam ? FD_PACK_IB_TYPE_BAM : FD_PACK_IB_TYPE_NORMAL, &id, NULL )==1UL );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
    head = fd_pack_peek_bundle_candidate( pack, bam, &hint, NULL );
    FD_TEST( head && candidate_test_txn_id( head->txnp )==800UL );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

static void
test_deferred_slot_rollover( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 1 );
  ulong deleted;
  fill_write_cost_x( pack, 0UL, ULONG_MAX );
  fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
  make_transaction1( txn->txnp, 700UL, 1400000U, 32U, 5.0, "X", "", NULL, NULL );
  FD_TEST( fd_pack_insert_txn_fini( pack, txn, ULONG_MAX, &deleted )>=0 );
  insert_bam_candidate_test( pack, 701UL, 1UL, 1400000U, 1U, "X", "", 0 );
  int flags = FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BUNDLE;
  for( ulong i=0UL; i<64UL; i++ ) {
    FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                                0UL, FD_PACK_SCHEDULE_TXN, outcome.results ) );
    FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                      0UL, flags, outcome.results ) );
  }
  ulong hint;
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
  /* Compressed slots start at 51 and cycle through [51,65535]. */
  for( ulong i=0UL; i<USHORT_MAX-50UL; i++ ) fd_pack_end_block( pack );
  fd_pack_set_initializer_bundles_ready( pack );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
  FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                             0UL, FD_PACK_SCHEDULE_TXN, outcome.results )==1UL );
  FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==700UL );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                   0UL, flags, outcome.results )==1UL );
  FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==701UL );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );

  /* A partially spent budget must survive the same rollover. */
  pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 0 );
  for( ulong i=0UL; i<USHORT_MAX-51UL; i++ ) fd_pack_end_block( pack );
  fd_pack_set_initializer_bundles_ready( pack );
  fill_block_capacity( pack, 1 );
  insert_bam_candidate_test( pack, 700UL, 1UL, 1400000U, 1U, "X", "", 0 );
  insert_bam_candidate_test( pack, 701UL, 1UL, 2000U, 0U, "X", "", 0 );
  for( ulong i=0UL; i<FD_PACK_BUNDLE_SKIP_CNT-1UL; i++ )
    FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                      0UL, flags, outcome.results ) );
  FD_TEST( candidate_test_txn_id( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL )->txnp )==700UL );
  fd_pack_end_block( pack );
  fd_pack_set_initializer_bundles_ready( pack );
  fill_block_capacity( pack, 1 );
  FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                    0UL, flags, outcome.results ) );
  FD_TEST( candidate_test_txn_id( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL )->txnp )==701UL );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* A pack that never held BAM work keeps upstream's slot counter: a marker
   left from the previous cycle defers its transaction again in the one
   slot that reuses the number. */
static void
test_deferred_slot_rollover_without_bam( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 1 );
  ulong deleted;
  fill_write_cost_x( pack, 0UL, ULONG_MAX );
  fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
  make_transaction1( txn->txnp, 700UL, 1400000U, 32U, 5.0, "X", "", NULL, NULL );
  FD_TEST( fd_pack_insert_txn_fini( pack, txn, ULONG_MAX, &deleted )>=0 );
  for( ulong i=0UL; i<64UL; i++ )
    FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                                0UL, FD_PACK_SCHEDULE_TXN, outcome.results ) );
  for( ulong i=0UL; i<USHORT_MAX-50UL; i++ ) fd_pack_end_block( pack );
  FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                              0UL, FD_PACK_SCHEDULE_TXN, outcome.results ) );
  fd_pack_end_block( pack );
  FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                             0UL, FD_PACK_SCHEDULE_TXN, outcome.results )==1UL );
  FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==700UL );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Deferral counts each bundle member once when parked and advances
   bundle_scan_head so later peeks reach eligible bundles in O(1). */
static void
test_deferred_bundle_skip_count( void ) {
  for( int bam=0; bam<2; bam++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, sizeof(ulong), 1 );
    fill_write_cost_x( pack, 10000UL, 1000UL );
    int flags = FD_PACK_SCHEDULE_BUNDLE | (bam ? FD_PACK_SCHEDULE_BAM_ONLY : 0);
    insert_ordinal_test_bundle( pack, 600UL, 3UL, bam, FD_PACK_IB_TYPE_NONE, "X" );
    FD_TEST( bundle_skip_cnt( pack )==(bam ? FD_PACK_BUNDLE_SKIP_CNT : UPSTREAM_SKIP_CNT) );
    ulong before[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_CNT ], after[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_CNT ];
    fd_pack_get_sched_metrics( pack, before );
    ulong hint;
    for( ulong i=0UL; i<bundle_skip_cnt( pack ); i++ ) {
      fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, bam, &hint, NULL );
      FD_TEST( head && candidate_test_txn_id( head->txnp )==600UL );
      FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results ) );
    }
    fd_pack_get_sched_metrics( pack, after );
    FD_TEST( after[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_DEFERRED_IDX ]==before[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_DEFERRED_IDX ]+3UL );
    insert_ordinal_test_bundle( pack, 650UL, 2UL, 0, FD_PACK_IB_TYPE_NONE, "" );
    insert_ordinal_test_bundle( pack, 700UL, 1UL, 1, FD_PACK_IB_TYPE_NONE, "" );
    fd_txn_e_t const * head = fd_pack_peek_bundle_candidate( pack, bam, &hint, NULL );
    FD_TEST( head && candidate_test_txn_id( head->txnp )==(bam ? 700UL : 650UL) );
    fd_pack_get_sched_metrics( pack, before );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==(bam ? 1UL : 2UL) );
    FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==(bam ? 700UL : 650UL) );
    fd_pack_get_sched_metrics( pack, after );
    FD_TEST( after[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_DEFERRED_IDX ]==before[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_DEFERRED_IDX ] );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

/* As upstream, deferring a pre-rotation bundle is not counted as
   WRITE_COST_DEFERRED in either mode. */
static void
test_deferred_pre_rotation_not_counted( void ) {
  for( int bam=0; bam<2; bam++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, sizeof(ulong), 1 );
    fill_write_cost_x( pack, 10000UL, 1000UL );
    fd_pack_set_rotation_end_ns( pack, 5L );
    if( bam ) fd_pack_bam_enable( pack );
    fd_txn_e_t * slots[ 1 ];
    fd_txn_e_t * const * b = fd_pack_insert_bundle_init( pack, slots, 1UL );
    make_transaction1( b[ 0 ]->txnp, 777UL, 1400000U, 32U, 5.0, "X", "", NULL, NULL );
    b[ 0 ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
    b[ 0 ]->txnp->scheduler_arrival_time_nanos = 10L;
    ulong id = 777UL, deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, b, 1UL, 1000UL, FD_PACK_IB_TYPE_NONE, &id, &deleted )>=0 );
    ulong before[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_CNT ], after[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_CNT ];
    fd_pack_get_sched_metrics( pack, before );
    ulong attempt_cnt = 2UL*bundle_skip_cnt( pack )+1UL; /* Two full retry countdowns */
    for( ulong i=0UL; i<attempt_cnt; i++ )
      FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, FD_PACK_SCHEDULE_BUNDLE, outcome.results ) );
    fd_pack_get_sched_metrics( pack, after );
    FD_TEST( after[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_IDX ]==before[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_IDX ]+attempt_cnt );
    FD_TEST( after[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_DEFERRED_IDX ]==before[ FD_METRICS_ENUM_PACK_TXN_SCHEDULE_RESULT_V_WRITE_COST_DEFERRED_IDX ] );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

/* Neither readiness from another mode nor readiness from a stale or
   out-of-pool index permits dispatch.  Pool reservations alone leave the
   view valid. */
static void
test_bam_candidate_hint_lifetime( void ) {
  for( int mutation=0; mutation<13; mutation++ ) {
    fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 1 );
    insert_bam_candidate_test( pack, 700UL, 1UL, 2000U, 0U, "X", "", 0 );
    ulong hint;
    fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( pack, mutation==0 ? 0 : 1, &hint, NULL );
    FD_TEST( candidate && candidate_test_txn_id( candidate->txnp )==700UL );
    fd_ed25519_sig_t signature;
    fd_memcpy( signature, fd_txn_get_signatures( TXN(candidate->txnp), candidate->txnp->payload ), sizeof(signature) );
    switch( mutation ) {
      case 0: break; /* wrong mode */
      case 1: insert_bam_candidate_test( pack, 701UL, 1UL, 2000U, 0U, "Y", "", 0 ); break;
      case 2: FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)(void const *)signature )==1UL ); break;
      case 3: FD_TEST( fd_pack_delete_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)signature, UINT_MAX, 9U )==1UL ); break;
      case 4: (void)fd_pack_expire_before( pack, 0UL ); break;
      case 5: fd_pack_end_block( pack ); break;
      case 6: fd_pack_clear_all( pack ); break;
      case 7: {
        fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
        make_transaction1( txn->txnp, 701UL, 2000U, 32U, 5.0, "Y", "", NULL, NULL );
        ulong deleted;
        FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &deleted )>=0 );
        break;
      }
      case 8: {
        fd_txn_e_t * slots[1];
        fd_pack_insert_bundle_init( pack, slots, 1UL );
        fd_pack_insert_bundle_cancel( pack, slots, 1UL );
        fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
        fd_pack_insert_txn_cancel( pack, txn );
        break;
      }
      case 9: FD_TEST( fd_pack_schedule_next_microblock( pack, 0UL, 0UL, 0, outcome.results )==0UL ); break;
      case 10: fd_pack_set_initializer_bundles_ready( pack ); break;
      case 11: { fd_pack_rebate_t rebate = {0}; fd_pack_rebate_cus( pack, &rebate ); break; }
      /* One past the pool of pack_depth+1+2*FD_PACK_MAX_TXN_PER_BUNDLE */
      case 12: hint = (hint & ~(ulong)USHORT_MAX) | (64UL+1UL+2UL*FD_PACK_MAX_TXN_PER_BUNDLE); break;
    }
    int flags = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY | FD_PACK_SCHEDULE_BAM_READY;
    FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                                               0UL, flags, hint, NULL, NULL, outcome.results )==(mutation==8) );
    if( mutation==8 ) FD_TEST( candidate_test_txn_id( outcome.results[0].txnp )==700UL );
    /* No hint and no readiness are separately fail-closed, even with full permission. */
    FD_TEST( fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                               0UL, flags, outcome.results )==0UL );
    (void)fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL );
    FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK,
                                                               0UL, flags & ~FD_PACK_SCHEDULE_BAM_READY, hint, NULL, NULL, outcome.results )==0UL );
    FD_TEST( !!fd_pack_current_block_cost( pack )==(mutation==8) );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

static void
test_bam_candidate_initializer_states( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 2UL, 8UL, 48UL, 0 );
  void const * meta = &outcome;
  ulong hint;
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint, &meta ) );
  FD_TEST( !meta && hint==ULONG_MAX );
  insert_bam_candidate_test( pack, 700UL, 1UL, 2000U, 1U, "X", "", 0 );
  insert_mode_test_bundle( pack, 710UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_BAM, NULL );
  int full = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY;
  int single = FD_PACK_SCHEDULE_BAM_SINGLE | FD_PACK_SCHEDULE_BAM_ONLY;
  FD_TEST( !fd_pack_peek_bundle_meta( pack ) );
  fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( pack, 1, &hint, &meta );
  FD_TEST( candidate && (candidate->txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE) );
  FD_TEST( !meta && hint!=ULONG_MAX );
  for( ulong i=0UL; i<128UL; i++ )
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==0UL );
  FD_TEST( !fd_pack_current_block_cost( pack ) );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, full, outcome.results )==1UL );
  FD_TEST( outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  /* Completion releases account locks, but only the rebate releases Pending. */
  meta = &outcome;
  candidate = fd_pack_peek_bundle_candidate( pack, 1, &hint, &meta );
  FD_TEST( candidate && candidate_test_txn_id( candidate->txnp )==700UL );
  FD_TEST( !meta && hint!=ULONG_MAX ); /* Pending suppresses metadata only. */
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==0UL );
  fd_pack_rebate_t rebate = { .ib_result=-1 };
  fd_pack_rebate_cus( pack, &rebate );
  FD_TEST( !fd_pack_peek_bundle_meta( pack ) );
  meta = &outcome;
  candidate = fd_pack_peek_bundle_candidate( pack, 1, &hint, &meta );
  FD_TEST( candidate && candidate_test_txn_id( candidate->txnp )==700UL );
  FD_TEST( !meta && hint!=ULONG_MAX ); /* Failed blocks BAM dispatch for the slot. */
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL, single, outcome.results )==0UL );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, full, outcome.results )==0UL );
  fd_ed25519_sig_t sig;
  fd_memcpy( sig, fd_txn_get_signatures( TXN(candidate->txnp), candidate->txnp->payload ), sizeof(sig) );
  FD_TEST( fd_pack_delete_transaction( pack, (fd_ed25519_sig_t const *)(void const *)&sig )==1UL );

  /* Restricted permission never grants worker eligibility to Block Engine. */
  fd_pack_end_block( pack );
  fd_pack_set_initializer_bundles_ready( pack );
  insert_mode_test_bundle( pack, 711UL, FD_TXN_M_TPU_SOURCE_BUNDLE, FD_PACK_IB_TYPE_NONE, NULL );
  candidate = fd_pack_peek_bundle_candidate( pack, 0, &hint, &meta );
  FD_TEST( candidate && candidate_test_txn_id( candidate->txnp )==711UL && meta );
  FD_TEST( fd_pack_peek_bundle_meta( pack )==meta );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL,
                                   FD_PACK_SCHEDULE_BAM_SINGLE, outcome.results )==0UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Generic pack regression: initializer-bundle state machine behavior. */
static void
test_initializer_bundle_state_machine( void ) {
  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, 64UL, 0 );
  ulong deleted;

  /* [Not Initialized] holds regular bundles until an initializer runs. */
  FD_TEST( insert_generic_bundle( pack, 0UL, "ab", 10.0, 0, NULL, &deleted )>=0 );
  FD_TEST( schedule_bundle( pack, 0UL )==0UL );
  FD_TEST( insert_generic_bundle( pack, 2UL, "c", 10.0, 1, NULL, &deleted )>=0 );
  FD_TEST( schedule_bundle( pack, 0UL )==1UL );
  FD_TEST( outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  fd_pack_microblock_complete( pack, 0UL );

  /* [Pending] until the rebate reports success, then [Ready]. */
  FD_TEST( schedule_bundle( pack, 0UL )==0UL );
  fd_pack_rebate_t rebate[1] = {{ .total_cost_rebate=5000U, .ib_result=1 }};
  fd_pack_rebate_cus( pack, rebate );
  FD_TEST( schedule_bundle( pack, 0UL )==2UL );
  FD_TEST( !(outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE) );
  fd_pack_microblock_complete( pack, 0UL );
  fd_pack_end_block( pack );

  /* A second initializer replaces the first. */
  FD_TEST( insert_generic_bundle( pack, 3UL, "d", 10.0, 1, NULL, &deleted )>=0 );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL );
  FD_TEST( insert_generic_bundle( pack, 4UL, "e", 10.0, 1, NULL, &deleted )>=0 );
  FD_TEST( deleted==1UL );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL );
  FD_TEST( schedule_bundle( pack, 0UL )==1UL );
  FD_TEST( outcome.results[0].txnp->flags & FD_TXN_P_FLAGS_INITIALIZER_BUNDLE );
  fd_pack_microblock_complete( pack, 0UL );

  /* End block resets to [Not Initialized]. */
  fd_pack_end_block( pack );
  FD_TEST( insert_generic_bundle( pack, 5UL, "f", 10.0, 0, NULL, &deleted )>=0 );
  FD_TEST( schedule_bundle( pack, 0UL )==0UL );
  fd_pack_clear_all( pack );

  /* [Failed] blocks regular bundles. */
  FD_TEST( insert_generic_bundle( pack, 6UL, "g", 10.0, 1, NULL, &deleted )>=0 );
  FD_TEST( schedule_bundle( pack, 0UL )==1UL );
  fd_pack_microblock_complete( pack, 0UL );
  *rebate = (fd_pack_rebate_t){ .total_cost_rebate=5000U, .ib_result=-1 };
  fd_pack_rebate_cus( pack, rebate );
  FD_TEST( insert_generic_bundle( pack, 7UL, "h", 10.0, 0, NULL, &deleted )>=0 );
  FD_TEST( schedule_bundle( pack, 0UL )==0UL );

  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Generic pack regression: opaque bundle metadata storage and lifetime. */
static void
test_bundle_metadata_persistence( void ) {
  typedef struct {
    ulong bundle_id;
    uint  commission;
    ulong custom_field;
  } test_meta_t;

  fd_pack_t * pack = init_all_with_meta( 64UL, 1UL, 8UL, sizeof(test_meta_t), 1 );
  test_meta_t meta = { .bundle_id=12345UL, .commission=42U, .custom_field=0xDEADBEEFUL };
  ulong deleted;
  FD_TEST( insert_generic_bundle( pack, 0UL, "a", 10.0, 0, &meta, &deleted )>=0 );

  test_meta_t const * stored = (test_meta_t const *)fd_pack_peek_bundle_meta( pack );
  FD_TEST( stored!=NULL );
  FD_TEST( stored->bundle_id==12345UL );
  FD_TEST( stored->commission==42 );
  FD_TEST( stored->custom_field==0xDEADBEEFUL );

  /* Scheduling consumes the metadata. */
  FD_TEST( schedule_bundle( pack, 0UL )==1UL );
  fd_pack_microblock_complete( pack, 0UL );
  FD_TEST( !fd_pack_peek_bundle_meta( pack ) );

  fd_pack_delete( fd_pack_leave( pack ) );
}

/* fd_pack_insert_bundle_fini reports the bundle member that caused a
   rejection through fd_pack_insert_bundle_reject_txn_idx. */
static void
test_bundle_reject_txn_idx( void ) {
  FD_LOG_NOTICE(( "TEST BUNDLE REJECT TXN IDX" ));
  fd_pack_t * pack = init_all( 1024UL, 1UL, 128UL, &outcome );

  fd_txn_e_t * _bundle[ FD_PACK_MAX_TXN_PER_BUNDLE ];
  ulong _deleted;

  fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, _bundle, 2UL );
  make_transaction1      ( bundle[ 0 ]->txnp, 100UL, 1000U, 100U, 12.0, "A", "B", NULL, NULL );
  make_nonce_transaction1( bundle[ 1 ]->txnp, 101UL, 11.0, 4, 5, 'h' );
  int result = fd_pack_insert_bundle_fini( pack, bundle, 2UL, 1000UL, 0, NULL, &_deleted );
  FD_TEST( result==FD_PACK_INSERT_REJECT_INVALID_NONCE );
  FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==1UL );

  bundle = fd_pack_insert_bundle_init( pack, _bundle, 2UL );
  make_transaction1( bundle[ 0 ]->txnp, 102UL, 1000U, 100U, 12.0, "C", "D", NULL, NULL );
  make_transaction1( bundle[ 1 ]->txnp, 103UL, 1000U, 100U, 11.0, "E", "F", NULL, NULL );
  /* The parser now owns the per-instruction account bound.  Use a
     Pack-owned validation failure to retain coverage that the exact failing
     bundle member is reported. */
  TXN( bundle[ 1 ]->txnp )->addr_table_lookup_cnt        = 1U;
  TXN( bundle[ 1 ]->txnp )->addr_table_adtl_writable_cnt = 20U;
  TXN( bundle[ 1 ]->txnp )->addr_table_adtl_cnt          = 60U;
  result = fd_pack_insert_bundle_fini( pack, bundle, 2UL, 1000UL, 0, NULL, &_deleted );
  FD_TEST( result==FD_PACK_INSERT_REJECT_ACCOUNT_CNT );
  FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==1UL );

  /* As upstream, a nonce conflict (never BAM) rejects the whole bundle
     after the per-member checks, so no member is reported.  That does
     not depend on the bundle size (test_pack.c sweeps sizes); a full
     bundle covers every pair. */
  ulong txn_cnt = FD_PACK_MAX_TXN_PER_BUNDLE;
  for( ulong dup_idx_0=0UL; dup_idx_0<txn_cnt; dup_idx_0++ ) {
    for( ulong dup_idx_1=dup_idx_0+1UL; dup_idx_1<txn_cnt; dup_idx_1++ ) {
      /* All transactions are nonce transactions.  Every other member
         gets a distinct nonce account, so only the pair conflicts. */
      bundle = fd_pack_insert_bundle_init( pack, _bundle, txn_cnt );
      for( ulong i=0UL; i<txn_cnt; i++ ) {
        make_nonce_transaction1( bundle[ i ]->txnp, i, 11.0, 4, 0, (char)( 'a'+i ) );
        bundle[ i ]->txnp->payload[ TXN( bundle[ i ]->txnp )->acct_addr_off+4UL*32UL ] = (uchar)(i+1UL);
      }
      make_nonce_transaction1( bundle[ dup_idx_0 ]->txnp, dup_idx_0, 11.0, 4, 0, 'D' );
      make_nonce_transaction1( bundle[ dup_idx_1 ]->txnp, dup_idx_1, 11.0, 4, 0, 'E' ); /* Same nonce key despite a different hash */
      result = fd_pack_insert_bundle_fini( pack, bundle, txn_cnt, 1000UL, 0, NULL, &_deleted );
      FD_TEST( result==FD_PACK_INSERT_REJECT_NONCE_CONFLICT );
      FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );

      /* Two nonce transactions among non-nonce transactions */
      bundle = fd_pack_insert_bundle_init( pack, _bundle, txn_cnt );
      for( ulong i=0UL; i<txn_cnt; i++ ) make_transaction1( bundle[ i ]->txnp, i, 1000U, 100U, 12.0-(double)i, "A", "B", NULL, NULL );
      make_nonce_transaction1( bundle[ dup_idx_0 ]->txnp, dup_idx_0, 11.0, 4, 0, 'D' );
      make_nonce_transaction1( bundle[ dup_idx_1 ]->txnp, dup_idx_1, 11.0, 4, 0, 'D' );
      result = fd_pack_insert_bundle_fini( pack, bundle, txn_cnt, 1000UL, 0, NULL, &_deleted );
      FD_TEST( result==FD_PACK_INSERT_REJECT_NONCE_CONFLICT );
      FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );
    }
  }
  FD_TEST( fd_pack_avail_txn_cnt( pack )==0UL );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  fd_pack_delete( fd_pack_leave( pack ) );
}

/* make_nonce_transaction1 leaves source_tpu as the reused pool entry had
   it.  These fixtures set it, and trim the AdvanceNonce account list to
   acct_cnt.  Accounts 0 and 1 are the fixture's only signers. */
static void
make_nonce_scope_transaction1( fd_txn_p_t * txnp,
                               ulong        i,
                               uchar        nonce_acct_idx,
                               uchar        nonce_auth_idx,
                               uchar        acct_cnt,
                               ulong        source_tpu ) {
  make_nonce_transaction1( txnp, i, 11.0, nonce_acct_idx, nonce_auth_idx, 'n' );
  TXN( txnp )->instr[ 0 ].acct_cnt = acct_cnt;
  txnp->source_tpu = (uchar)source_tpu;
  txnp->flags      = 0U;
}

static void
make_scope_transaction1( fd_txn_p_t * txnp,
                         ulong        i,
                         char const * writes,
                         ulong        source_tpu ) {
  make_transaction1( txnp, i, 1000U, 500U, 11.0, writes, "", NULL, NULL );
  txnp->source_tpu = (uchar)source_tpu;
}

/* As upstream, a bundle member advancing a pending singleton's nonce
   replaces it as soon as it is examined, even if the bundle is later
   rejected for another member. */
static void
test_rejected_bundle_replaces_singleton_nonce( void ) {
  FD_LOG_NOTICE(( "TEST REJECTED BUNDLE REPLACES SINGLETON NONCE" ));
  ulong const quic = FD_TXN_M_TPU_SOURCE_QUIC;
  ulong const jito = FD_TXN_M_TPU_SOURCE_BUNDLE;
  fd_pack_t * pack = init_all( 16UL, 1UL, 16UL, &outcome );
  int const expected[ 3 ] = { FD_PACK_INSERT_REJECT_ACCOUNT_CNT, FD_PACK_INSERT_REJECT_INVALID_NONCE,
                              FD_PACK_INSERT_REJECT_NONCE_CONFLICT };
  for( ulong k=0UL; k<3UL; k++ ) {
    fd_txn_e_t * singleton = fd_pack_insert_txn_init( pack );
    make_nonce_scope_transaction1( singleton->txnp, 9000UL+10UL*k, 4U, 0U, 3U, quic );
    ulong deleted;
    FD_TEST( fd_pack_insert_txn_fini( pack, singleton, 100UL, &deleted )==FD_PACK_INSERT_ACCEPT_NONCE_NONVOTE_ADD );

    fd_txn_e_t * storage[ 2 ];
    fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, storage, 2UL );
    make_nonce_scope_transaction1( bundle[0]->txnp, 9001UL+10UL*k, 4U, 0U, 3U, jito );
    if( k==0UL ) {
      make_nonce_scope_transaction1( bundle[1]->txnp, 9002UL, 5U, 1U, 3U, jito );
      TXN( bundle[1]->txnp )->addr_table_lookup_cnt        = 1U;
      TXN( bundle[1]->txnp )->addr_table_adtl_writable_cnt = 20U;
      TXN( bundle[1]->txnp )->addr_table_adtl_cnt          = 60U;
    } else {
      make_nonce_scope_transaction1( bundle[1]->txnp, 9002UL+10UL*k, 4U, k==1UL ? 5U : 0U, 3U, jito );
    }
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 2UL, 100UL, 0, NULL, &deleted )==expected[ k ] );
    FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==(k<2UL ? 1UL : ULONG_MAX) );
    FD_TEST( deleted==1UL && !fd_pack_avail_txn_cnt( pack ) );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  }
}

/* Outside BAM, nonce handling is upstream's.  Short AdvanceNonce forms are
   ordinary work with their own expiry, an unsigned canonical authority is
   INVALID_NONCE, and nonce members do not exempt a bundle from the
   expires_at the pack tile computes from its other members. */
static void
test_non_bam_nonce_matches_upstream( void ) {
  FD_LOG_NOTICE(( "TEST NON-BAM NONCE MATCHES UPSTREAM" ));
  for( ulong source=FD_TXN_M_TPU_SOURCE_QUIC; source<=FD_TXN_M_TPU_SOURCE_BUNDLE; source++ ) {
    fd_pack_t * pack = init_all( 128UL, 1UL, 128UL, &outcome );
    FD_TEST( !fd_pack_expire_before( pack, 300UL ) );

    ulong i = 10000UL*source;
    ulong deleted;
    fd_txn_e_t * txn;

    for( uchar acct_cnt=1U; acct_cnt<3U; acct_cnt++ ) {
      txn = fd_pack_insert_txn_init( pack );
      make_nonce_scope_transaction1( txn->txnp, i++, 0U, 0U, acct_cnt, source );
      FD_TEST( fd_pack_insert_txn_fini( pack, txn, 299UL, &deleted )==FD_PACK_INSERT_REJECT_EXPIRED );
      txn = fd_pack_insert_txn_init( pack );
      make_nonce_scope_transaction1( txn->txnp, i++, 0U, 0U, acct_cnt, source );
      FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &deleted )==FD_PACK_INSERT_ACCEPT_NONVOTE_ADD );
    }
    for( uchar nonce_acct_idx=0U; nonce_acct_idx<8U; nonce_acct_idx=(uchar)(nonce_acct_idx+4U) ) {
      txn = fd_pack_insert_txn_init( pack );
      make_nonce_scope_transaction1( txn->txnp, i++, nonce_acct_idx, 5U, 3U, source );
      FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &deleted )==FD_PACK_INSERT_REJECT_INVALID_NONCE );
    }
    /* A signed canonical nonce ignores a stale expires_at and lives until
       expire_before (300) + FD_PACK_NONCE_SYNTHETIC_LIFETIME */
    txn = fd_pack_insert_txn_init( pack );
    make_nonce_scope_transaction1( txn->txnp, i++, 4U, 0U, 3U, source );
    FD_TEST( fd_pack_insert_txn_fini( pack, txn, 100UL, &deleted )==FD_PACK_INSERT_ACCEPT_NONCE_NONVOTE_ADD );
    FD_TEST( !fd_pack_expire_before( pack, 300UL+FD_PACK_NONCE_SYNTHETIC_LIFETIME ) );
    FD_TEST( fd_pack_expire_before( pack, 301UL+FD_PACK_NONCE_SYNTHETIC_LIFETIME )==1UL );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
    /* Not the synthetic nonce lifetime, which would end at 800 */
    FD_TEST( !fd_pack_expire_before( pack, 1000UL ) );
    FD_TEST( fd_pack_expire_before( pack, 1001UL )==2UL );

    fd_txn_e_t * _bundle[ 2 ];
    fd_txn_e_t * const * bundle;
    for( uchar acct_cnt=2U; acct_cnt<4U; acct_cnt++ ) {
      bundle = fd_pack_insert_bundle_init( pack, _bundle, 2UL );
      make_scope_transaction1      ( bundle[ 0 ]->txnp, i++, "A", source );
      make_nonce_scope_transaction1( bundle[ 1 ]->txnp, i++, 0U, 0U, acct_cnt, source );
      FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 2UL, 1000UL, 0, NULL, &deleted )==FD_PACK_INSERT_REJECT_EXPIRED );
      FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );
    }
    bundle = fd_pack_insert_bundle_init( pack, _bundle, 2UL );
    make_scope_transaction1      ( bundle[ 0 ]->txnp, i++, "A", source );
    make_nonce_scope_transaction1( bundle[ 1 ]->txnp, i++, 0U, 5U, 3U, source );
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 2UL, 2000UL, 0, NULL, &deleted )==FD_PACK_INSERT_REJECT_INVALID_NONCE );
    FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==1UL );
    FD_TEST( !fd_pack_avail_txn_cnt( pack ) );

    /* A nonce-only bundle expires at the caller's expires_at */
    bundle = fd_pack_insert_bundle_init( pack, _bundle, 2UL );
    make_nonce_scope_transaction1( bundle[ 0 ]->txnp, i++, 4U, 0U, 3U, source );
    make_nonce_scope_transaction1( bundle[ 1 ]->txnp, i++, 5U, 1U, 3U, source );
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 2UL, 2000UL, 0, NULL, &deleted )==FD_PACK_INSERT_ACCEPT_NONCE_NONVOTE_ADD );
    FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );
    FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
    FD_TEST( !fd_pack_expire_before( pack, 2000UL ) );
    FD_TEST( fd_pack_expire_before( pack, 2001UL )==2UL );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  }
}

/* As in jito-solana, BAM leaves durable nonces to the execution bank: no
   AdvanceNonce form is INVALID_NONCE or enters the noncemap, so batches and
   members advancing the same nonce are all admitted (the bank fails the
   later ones), and BAM work never expires by blockhash height. */
static void
test_bam_nonce_exemptions( void ) {
  FD_LOG_NOTICE(( "TEST BAM NONCE EXEMPTIONS" ));
  fd_pack_t * pack = init_all( 128UL, 1UL, 128UL, &outcome );
  FD_TEST( !fd_pack_expire_before( pack, 300UL ) );

  ulong const bam = FD_TXN_M_TPU_SOURCE_BAM;
  ulong i = 90000UL;
  ulong deleted;
  fd_txn_e_t * _bundle[ 3 ];
  fd_txn_e_t * const * bundle;

  /* Short forms, an unsigned authority, then the same signed nonce twice */
  uchar const singles[ 6 ][ 3 ] = { {0,5,1}, {0,5,2}, {0,5,3}, {4,5,3}, {4,0,3}, {4,0,3} };
  for( ulong k=0UL; k<6UL; k++ ) {
    bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
    make_nonce_scope_transaction1( bundle[ 0 ]->txnp, i++, singles[k][0], singles[k][1], singles[k][2], bam );
    bundle[ 0 ]->bam = (fd_txn_bam_t){ .seq_id=(uint)k };
    FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 100UL, FD_PACK_IB_TYPE_NONE, NULL, &deleted )==FD_PACK_INSERT_ACCEPT_NONVOTE_ADD );
    FD_TEST( !deleted && fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );
    FD_TEST( !(bundle[ 0 ]->txnp->flags & FD_TXN_P_FLAGS_DURABLE_NONCE) );
  }

  /* [A(N),X,B(N)] reaches the bank, which fails B */
  bundle = fd_pack_insert_bundle_init( pack, _bundle, 3UL );
  make_nonce_scope_transaction1( bundle[ 0 ]->txnp, i++, 4U, 0U, 3U, bam );
  make_scope_transaction1      ( bundle[ 1 ]->txnp, i++, "A", bam );
  make_nonce_scope_transaction1( bundle[ 2 ]->txnp, i++, 4U, 0U, 3U, bam );
  for( ulong j=0UL; j<3UL; j++ ) {
    bundle[ j ]->bam = (fd_txn_bam_t){ .seq_id=6U, .batch_idx=(uchar)j, .revert_on_error=1 };
  }
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 3UL, 100UL, FD_PACK_IB_TYPE_NONE, NULL, &deleted )==FD_PACK_INSERT_ACCEPT_NONVOTE_ADD );
  FD_TEST( !deleted && fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );

  /* So does [X,A(N)] with an unsigned authority */
  bundle = fd_pack_insert_bundle_init( pack, _bundle, 2UL );
  make_scope_transaction1      ( bundle[ 0 ]->txnp, i++, "A", bam );
  make_nonce_scope_transaction1( bundle[ 1 ]->txnp, i++, 4U, 5U, 3U, bam );
  for( ulong j=0UL; j<2UL; j++ ) bundle[ j ]->bam = (fd_txn_bam_t){ .seq_id=7U, .batch_idx=(uchar)j };
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 2UL, 100UL, FD_PACK_IB_TYPE_NONE, NULL, &deleted )==FD_PACK_INSERT_ACCEPT_NONVOTE_ADD );
  FD_TEST( !deleted && fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );
  FD_TEST( !(bundle[ 1 ]->txnp->flags & FD_TXN_P_FLAGS_DURABLE_NONCE) );

  /* A BAM initializer bundle is BAM work whatever its members' source */
  bundle = fd_pack_insert_bundle_init( pack, _bundle, 1UL );
  make_nonce_scope_transaction1( bundle[ 0 ]->txnp, i++, 0U, 5U, 3U, FD_TXN_M_TPU_SOURCE_UDP );
  FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 100UL, FD_PACK_IB_TYPE_BAM, NULL, &deleted )==FD_PACK_INSERT_ACCEPT_NONVOTE_ADD );
  FD_TEST( fd_pack_insert_bundle_reject_txn_idx( pack )==ULONG_MAX );

  FD_TEST( fd_pack_avail_txn_cnt( pack )==12UL );
  FD_TEST( !fd_pack_expire_before( pack, ULONG_MAX ) );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==12UL );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
}

/* A BAM single can carry the exact payload of a pending TPU durable-nonce
   transaction: BAM bypasses prepack signature deduplication and leaves
   nonce checks to the bank.  fd_pack_verify must accept either order. */
static void
test_bam_copy_of_nonce_txn_verifies( void ) {
  FD_LOG_NOTICE(( "TEST BAM COPY OF NONCE TXN VERIFIES" ));
  for( int bam_first=0; bam_first<2; bam_first++ ) {
    fd_pack_t * pack = init_all( 64UL, 1UL, 128UL, &outcome );
    for( int i=0; i<2; i++ ) {
      ulong deleted;
      if( i==bam_first ) {
        fd_txn_e_t * slots[ 1 ];
        fd_txn_e_t * const * bundle = fd_pack_insert_bundle_init( pack, slots, 1UL );
        make_nonce_scope_transaction1( bundle[ 0 ]->txnp, 95000UL, 4U, 0U, 3U, FD_TXN_M_TPU_SOURCE_BAM );
        bundle[ 0 ]->bam = (fd_txn_bam_t){ .seq_id=7U, .scheduler_gen=9U };
        FD_TEST( fd_pack_insert_bundle_fini( pack, bundle, 1UL, 100UL, FD_PACK_IB_TYPE_NONE, NULL, &deleted )==FD_PACK_INSERT_ACCEPT_NONVOTE_ADD );
      } else {
        fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
        make_nonce_scope_transaction1( txn->txnp, 95000UL, 4U, 0U, 3U, FD_TXN_M_TPU_SOURCE_UDP );
        FD_TEST( fd_pack_insert_txn_fini( pack, txn, 100UL, &deleted )==FD_PACK_INSERT_ACCEPT_NONCE_NONVOTE_ADD );
      }
      FD_TEST( !deleted );
    }
    FD_TEST( fd_pack_avail_txn_cnt( pack )==2UL );
    FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
    fd_pack_delete( fd_pack_leave( pack ) );
  }
}

static void
make_sys_alloc_txn( fd_txn_p_t *  txnp,
                    ulong         i,
                    uint          disc,
                    ulong const * spaces,
                    ulong         instr_cnt ) {
  uchar *    p  = txnp->payload;
  fd_txn_t * t  = TXN( txnp );
  txnp->source_tpu = FD_TXN_M_TPU_SOURCE_UDP; txnp->source_ipv4 = 0U; txnp->flags = 0U;
  *(p++) = 1;
  fd_memcpy( p, &i, sizeof(ulong) );
  fd_memcpy( p+sizeof(ulong), SIGNATURE_SUFFIX, FD_TXN_SIGNATURE_SZ-sizeof(ulong)-sizeof(uint) );
  fd_memcpy( p+FD_TXN_SIGNATURE_SZ-sizeof(uint), &disc, sizeof(uint) );
  p += FD_TXN_SIGNATURE_SZ;

  *t = (fd_txn_t){ .transaction_version=FD_TXN_VLEGACY, .signature_cnt=1, .signature_off=1,
                   .message_off=FD_TXN_SIGNATURE_SZ+1UL, .readonly_unsigned_cnt=1,
                   .acct_addr_cnt=2, .acct_addr_off=FD_TXN_SIGNATURE_SZ+1UL, .instr_cnt=(ushort)instr_cnt };
  *p = 'a'+0x80; fd_memcpy( p+1, &i, sizeof(ulong) ); memset( p+9, 'A', FD_TXN_ACCT_ADDR_SZ-9 ); p += FD_TXN_ACCT_ADDR_SZ;
  memset( p, 0, FD_TXN_ACCT_ADDR_SZ ); p += FD_TXN_ACCT_ADDR_SZ; /* System program */

  for( ulong k=0UL; k<instr_cnt; k++ ) {
    t->instr[ k ] = (fd_txn_instr_t){ .program_id=1, .acct_cnt=1, .acct_off=(ushort)(p-txnp->payload) };
    *(p++) = 0;
    uchar * d0 = p;
    t->instr[ k ].data_off = (ushort)(p-txnp->payload);
    FD_STORE( uint, p, disc ); p += 4UL;
    if( disc==3U || disc==9U ) {
      memset( p, 0, 32UL ); p += 32UL;
      FD_STORE( ulong, p, 4UL ); p += 8UL;
      memcpy( p, "seed", 4UL ); p += 4UL;
    }
    if( disc==0U || disc==3U || disc==13U ) { FD_STORE( ulong, p, 0UL ); p += 8UL; }
    FD_STORE( ulong, p, spaces[ k ] ); p += 8UL;
    if( disc!=8U ) { memset( p, 0, 32UL ); p += 32UL; }
    t->instr[ k ].data_sz = (ushort)(p-d0);
  }
  txnp->payload_sz = (ushort)(p-txnp->payload);
}

static void
insert_sys_alloc_bam( fd_pack_t * pack, ulong id, ulong const * spaces, ulong instr_cnt,
                      uint seq_id, fd_ed25519_sig_t * opt_sig ) {
  fd_txn_e_t * slots[ 1 ];
  fd_txn_e_t * const * b = fd_pack_insert_bundle_init( pack, slots, 1UL );
  make_sys_alloc_txn( b[ 0 ]->txnp, id, 8U, spaces, instr_cnt );
  b[ 0 ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
  b[ 0 ]->bam = (fd_txn_bam_t){ .seq_id=seq_id, .scheduler_gen=1U };
  if( opt_sig ) fd_memcpy( opt_sig, txnp_get_signatures( b[ 0 ]->txnp ), sizeof(fd_ed25519_sig_t) );
  ulong deleted;
  FD_TEST( fd_pack_insert_bundle_fini( pack, b, 1UL, ULONG_MAX, FD_PACK_IB_TYPE_NONE, NULL, &deleted )>=0 );
}

static void
make_sys_raw_txn( fd_txn_p_t *         txnp,
                  ulong                i,
                  uchar const * const * datas,
                  ushort const *       data_szs,
                  ulong                instr_cnt ) {
  uchar *    p  = txnp->payload;
  fd_txn_t * t  = TXN( txnp );
  txnp->source_tpu = FD_TXN_M_TPU_SOURCE_UDP; txnp->source_ipv4 = 0U; txnp->flags = 0U;
  *(p++) = 1;
  fd_memcpy( p, &i, sizeof(ulong) );
  fd_memcpy( p+sizeof(ulong), SIGNATURE_SUFFIX, sizeof(SIGNATURE_SUFFIX) );
  memset( p+sizeof(ulong)+sizeof(SIGNATURE_SUFFIX), 0, sizeof(uint) );
  p += FD_TXN_SIGNATURE_SZ;

  *t = (fd_txn_t){ .transaction_version=FD_TXN_VLEGACY, .signature_cnt=1, .signature_off=1,
                   .message_off=FD_TXN_SIGNATURE_SZ+1UL, .readonly_unsigned_cnt=1,
                   .acct_addr_cnt=2, .acct_addr_off=FD_TXN_SIGNATURE_SZ+1UL, .instr_cnt=(ushort)instr_cnt };
  *p = 'a'+0x80; fd_memcpy( p+1, &i, sizeof(ulong) ); memset( p+9, 'A', FD_TXN_ACCT_ADDR_SZ-9 ); p += FD_TXN_ACCT_ADDR_SZ;
  memset( p, 0, FD_TXN_ACCT_ADDR_SZ ); p += FD_TXN_ACCT_ADDR_SZ; /* System program */

  for( ulong k=0UL; k<instr_cnt; k++ ) {
    ushort acct_off = (ushort)(p-txnp->payload);
    *(p++) = 0;
    t->instr[ k ] = (fd_txn_instr_t){ .program_id=1, .acct_cnt=1, .acct_off=acct_off,
                                      .data_off=(ushort)(p-txnp->payload), .data_sz=data_szs[ k ] };
    if( data_szs[ k ] ) { fd_memcpy( p, datas[ k ], data_szs[ k ] ); p += data_szs[ k ]; }
  }
  txnp->payload_sz = (ushort)(p-txnp->payload);
}

static void
test_alloc_cost_model( void ) {
  FD_LOG_NOTICE(( "TEST ALLOC COST MODEL" ));
  ulong const TEN_MIB = 10UL*1024UL*1024UL;
  uint const discs[ 5 ] = { 0U, 3U, 8U, 9U, 13U };
  ulong const cases[ 4 ][ 2 ] = { { TEN_MIB, TEN_MIB }, { TEN_MIB+1UL, 0UL }, { 2UL*TEN_MIB, 0UL }, { ULONG_MAX, 0UL } };
  fd_txn_p_t txnp[ 1 ];
  ulong alloc = 0UL;

  for( ulong d=0UL; d<5UL; d++ ) {
    for( ulong c=0UL; c<4UL; c++ ) {
      make_sys_alloc_txn( txnp, d*10UL+c, discs[ d ], &cases[ c ][ 0 ], 1UL );
      FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==cases[ c ][ 1 ] );
    }
  }
  ulong valid2[ 2 ] = { TEN_MIB, TEN_MIB }, valid3[ 3 ] = { TEN_MIB, TEN_MIB, 100UL };
  ulong mixed1[ 2 ] = { TEN_MIB, TEN_MIB+1UL }, mixed2[ 2 ] = { TEN_MIB+1UL, TEN_MIB }, mixed3[ 3 ] = { TEN_MIB, TEN_MIB, TEN_MIB+1UL };
  make_sys_alloc_txn( txnp, 100UL, 8U, valid2, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==2UL*TEN_MIB );
  make_sys_alloc_txn( txnp, 101UL, 8U, valid3, 3UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==2UL*TEN_MIB );
  /* Any System allocation over 10 MiB zeroes the whole transaction. */
  make_sys_alloc_txn( txnp, 102UL, 8U, mixed1, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  make_sys_alloc_txn( txnp, 103UL, 8U, mixed2, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  make_sys_alloc_txn( txnp, 104UL, 8U, mixed3, 3UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );

  /* Truncated owner/payload on any allocating System instruction must charge 0. */
  for( ulong d=0UL; d<5UL; d++ ) {
    make_sys_alloc_txn( txnp, 200UL+d, discs[ d ], &TEN_MIB, 1UL );
    TXN(txnp)->instr[ 0 ].data_sz = (ushort)(TXN(txnp)->instr[ 0 ].data_sz - 1U);
    FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  }
  /* Two 20-byte CreateAccount(10 MiB) instructions missing 32B owner charge 0. */
  uchar ca_valid[ 52 ] = {0};
  FD_STORE( uint,  ca_valid,      0U );
  FD_STORE( ulong, ca_valid+12UL, TEN_MIB );
  uchar const * ca_trunc2[ 2 ] = { ca_valid, ca_valid };
  ushort const  ca_trunc2_sz[ 2 ] = { 20U, 20U };
  make_sys_raw_txn( txnp, 210UL, ca_trunc2, ca_trunc2_sz, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );

  /* A truncated System instruction zeroes the transaction wherever it
     sits. */
  ushort const ca_val_then_trunc[ 2 ] = { 52U, 20U };
  ushort const ca_trunc_then_val[ 2 ] = { 20U, 52U };
  make_sys_raw_txn( txnp, 211UL, ca_trunc2, ca_val_then_trunc, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  make_sys_raw_txn( txnp, 212UL, ca_trunc2, ca_trunc_then_val, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );

  /* *_WITH_SEED: pack does not check seed UTF-8 (the runtime rejects an
     invalid seed, so this overestimates); seed_len==ULONG_MAX charges 0. */
  uint const seed_discs[ 2 ] = { 3U, 9U };
  for( ulong s=0UL; s<2UL; s++ ) {
    make_sys_alloc_txn( txnp, 220UL+s, seed_discs[ s ], &TEN_MIB, 1UL );
    txnp->payload[ TXN(txnp)->instr[ 0 ].data_off + 44UL ] = 0xFFU;
    FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
    make_sys_alloc_txn( txnp, 222UL+s, seed_discs[ s ], &TEN_MIB, 1UL );
    FD_STORE( ulong, txnp->payload + TXN(txnp)->instr[ 0 ].data_off + 36UL, ULONG_MAX );
    FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  }

  /* Non-allocating *_WITH_SEED (10=AssignWithSeed, 11=TransferWithSeed):
     valid decodes and invalid UTF-8 seeds (not checked) leave a following
     alloc counted; a truncated owner or seed_len==ULONG_MAX zeroes the
     transaction. */
  uchar assign_ws[ 77 ] = {0}; /* 4 + 32 base + 8 len(1) + 1 seed + 32 owner */
  FD_STORE( uint,  assign_ws,      10U );
  FD_STORE( ulong, assign_ws+36UL, 1UL );
  assign_ws[ 44 ] = 'a';
  uchar xfer_ws[ 53 ] = {0};   /* 4 + 8 lamports + 8 len(1) + 1 seed + 32 owner */
  FD_STORE( uint,  xfer_ws,        11U );
  FD_STORE( ulong, xfer_ws+12UL,   1UL );
  xfer_ws[ 20 ] = 'a';
  uchar const * aws_pair[ 2 ] = { assign_ws, ca_valid };
  uchar const * xws_pair[ 2 ] = { xfer_ws,   ca_valid };
  ushort const  aws_ok_sz[ 2 ]    = { 77U, 52U };
  ushort const  aws_trunc_sz[ 2 ] = { 76U, 52U };
  ushort const  xws_ok_sz[ 2 ]    = { 53U, 52U };
  ushort const  xws_trunc_sz[ 2 ] = { 52U, 52U };
  make_sys_raw_txn( txnp, 224UL, aws_pair, aws_ok_sz,    2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  make_sys_raw_txn( txnp, 225UL, aws_pair, aws_trunc_sz, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  assign_ws[ 44 ] = 0xFFU;
  make_sys_raw_txn( txnp, 226UL, aws_pair, aws_ok_sz,    2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  assign_ws[ 44 ] = 'a';
  FD_STORE( ulong, assign_ws+36UL, ULONG_MAX );
  make_sys_raw_txn( txnp, 227UL, aws_pair, aws_ok_sz,    2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );

  make_sys_raw_txn( txnp, 228UL, xws_pair, xws_ok_sz,    2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  make_sys_raw_txn( txnp, 229UL, xws_pair, xws_trunc_sz, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  xfer_ws[ 20 ] = 0xFFU;
  make_sys_raw_txn( txnp, 2290UL, xws_pair, xws_ok_sz,   2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  xfer_ws[ 20 ] = 'a';
  FD_STORE( ulong, xfer_ws+12UL, ULONG_MAX );
  make_sys_raw_txn( txnp, 2291UL, xws_pair, xws_ok_sz,   2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );

  /* A truncated non-allocating System instruction zeroes the
     transaction; valid short ones (e.g. AdvanceNonceAccount = 4B,
     Transfer = 12B) do not.  Unknown discriminants are skipped: the
     runtime rejects them, so this only overestimates. */
  uchar adv_nonce[ 4 ] = {0};   FD_STORE( uint, adv_nonce,  4U );
  uchar transfer[ 12 ] = {0};   FD_STORE( uint, transfer,   2U );
  uchar unknown[ 4 ]   = {0};   FD_STORE( uint, unknown,   99U );
  uchar const * seq_ok1[ 2 ]  = { adv_nonce, ca_valid }; ushort const seq_ok1_sz[ 2 ]  = {  4U, 52U };
  uchar const * seq_ok2[ 2 ]  = { transfer,  ca_valid }; ushort const seq_ok2_sz[ 2 ]  = { 12U, 52U };
  uchar const * seq_unk1[ 2 ] = { unknown,   ca_valid }; ushort const seq_unk1_sz[ 2 ] = {  4U, 52U };
  uchar const * seq_bad2[ 2 ] = { transfer,  ca_valid }; ushort const seq_bad2_sz[ 2 ] = {  4U, 52U };
  uchar const * seq_bad3[ 2 ] = { adv_nonce, ca_valid }; ushort const seq_bad3_sz[ 2 ] = {  0U, 52U };
  uchar const * seq_unk2[ 2 ] = { ca_valid,  unknown  }; ushort const seq_unk2_sz[ 2 ] = { 52U,  4U };
  make_sys_raw_txn( txnp, 230UL, seq_ok1,  seq_ok1_sz,  2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  make_sys_raw_txn( txnp, 231UL, seq_ok2,  seq_ok2_sz,  2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  make_sys_raw_txn( txnp, 232UL, seq_unk1, seq_unk1_sz, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  make_sys_raw_txn( txnp, 233UL, seq_bad2, seq_bad2_sz, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  make_sys_raw_txn( txnp, 234UL, seq_bad3, seq_bad3_sz, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  make_sys_raw_txn( txnp, 235UL, seq_unk2, seq_unk2_sz, 2UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );

  /* Every fixed-layout non-allocating System instruction decodes at its
     exact length (the following allocation counts) and zeroes the
     transaction one byte short. */
  uint   const fixed_discs[ 7 ] = { 1U, 2U, 4U, 5U, 6U, 7U, 12U };
  ushort const fixed_szs  [ 7 ] = { 36U, 12U, 4U, 12U, 36U, 36U, 4U };
  for( ulong d=0UL; d<7UL; d++ ) {
    uchar fixed[ 36 ] = {0};
    FD_STORE( uint, fixed, fixed_discs[ d ] );
    uchar const * fixed_pair[ 2 ] = { fixed, ca_valid };
    ushort const  exact_sz[ 2 ]   = { fixed_szs[ d ],                  52U };
    ushort const  short_sz[ 2 ]   = { (ushort)(fixed_szs[ d ]-1U),     52U };
    make_sys_raw_txn( txnp, 250UL+2UL*d, fixed_pair, exact_sz, 2UL );
    FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
    make_sys_raw_txn( txnp, 251UL+2UL*d, fixed_pair, short_sz, 2UL );
    FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==0UL );
  }

  /* Instruction data longer than FD_TXN_MTU_V0 (1232 bytes, possible in
     V1 transactions; this descriptor is legacy, only data_sz matters):
     the runtime's limited_deserialize fails once the owner crosses byte
     1232.  Pack does not apply that limit, which can only overestimate. */
  uchar big_seed[ 1300 ] = {0};
  FD_STORE( uint, big_seed, 3U );
  memset( big_seed+44UL, 'a', 1141UL );
  FD_STORE( ulong, big_seed+36UL, 1140UL );
  FD_STORE( ulong, big_seed+44UL+1140UL+8UL, TEN_MIB );
  uchar const * big_arr[ 1 ] = { big_seed };
  ushort const  big_ok_sz[ 1 ] = { 1232U };
  make_sys_raw_txn( txnp, 240UL, big_arr, big_ok_sz, 1UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
  FD_STORE( ulong, big_seed+36UL, 1141UL );
  FD_STORE( ulong, big_seed+44UL+1141UL+8UL, TEN_MIB );
  ushort const big_over_sz[ 1 ] = { 1233U };
  make_sys_raw_txn( txnp, 241UL, big_arr, big_over_sz, 1UL );
  FD_TEST( fd_pack_compute_cost( TXN(txnp), txnp->payload, NULL, NULL, NULL, NULL, &alloc )>0UL && alloc==TEN_MIB );
}

/* Reproduces MEV-13419: failed >10 MiB allocs charge 0, and a 2,700-bundle
   valid 2x10 MiB backlog defers in bounded retries without stalling
   ordinary BAM transfers. */
static void
test_bam_alloc_stall_regression( void ) {
  FD_LOG_NOTICE(( "TEST BAM ALLOC STALL REGRESSION" ));
  ulong const TEN_MIB = 10UL*1024UL*1024UL;
  ulong s_20m = 2UL*TEN_MIB, two_valid[ 2 ] = { TEN_MIB, TEN_MIB };
  int flags = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY;
  fd_pack_t * pack = init_all_with_meta( 8192UL, 2UL, 8UL, 48UL, 1 );
  uint seq = 1U;

  for( ulong k=0UL; k<10UL; k++ ) {
    insert_sys_alloc_bam( pack, 1000UL+k, &s_20m, 1UL, seq++, NULL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
    FD_TEST( outcome.results[ 0 ].txnp->pack_alloc==0U && fd_pack_microblock_complete( pack, 0UL )==1 );
  }
  for( ulong k=0UL; k<4UL; k++ ) {
    insert_sys_alloc_bam( pack, 2000UL+k, two_valid, 2UL, seq++, NULL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
    FD_TEST( outcome.results[ 0 ].txnp->pack_alloc==2U*(uint)TEN_MIB && fd_pack_microblock_complete( pack, 0UL )==1 );
  }

  ulong const flood_cnt = 2700UL, transfer_cnt = 180UL, stride = flood_cnt / transfer_cnt;
  ulong failed_attempts = 0UL;
  fd_ed25519_sig_t delete_sig;
  uint delete_seq = 0U;

  for( ulong g=0UL; g<transfer_cnt; g++ ) {
    for( ulong k=0UL; k<stride; k++ ) {
      uint s = seq++;
      int save = (g==0UL && k==0UL);
      if( save ) delete_seq = s;
      insert_sys_alloc_bam( pack, 10000UL+g*stride+k, two_valid, 2UL, s, save ? &delete_sig : NULL );
    }
    insert_bam_candidate_test( pack, 50000UL+g, 1UL, 2000U, 0U, "", "", 0 );
    for(;;) {
      ulong cnt = schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results );
      if( cnt ) {
        FD_TEST( cnt==1UL && candidate_test_txn_id( outcome.results[ 0 ].txnp )==50000UL+g );
        FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
        break;
      }
      FD_TEST( ++failed_attempts<=flood_cnt*FD_PACK_BUNDLE_SKIP_CNT );
    }
  }
  ulong hint;
  FD_TEST( failed_attempts==flood_cnt*FD_PACK_BUNDLE_SKIP_CNT && fd_pack_avail_txn_cnt( pack )==flood_cnt );
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) && !fd_pack_verify( pack, pack_verify_scratch ) );

  /* Deleting a deferred bundle and an active scan-head bundle keeps
     bundle_scan_head valid; end_block restores deferred bundles in FIFO. */
  FD_TEST( fd_pack_delete_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)&delete_sig, delete_seq, 1U )==1UL );
  fd_ed25519_sig_t head_sig;
  uint head_seq = seq++;
  insert_sys_alloc_bam( pack, 60000UL, two_valid, 2UL, head_seq, &head_sig );
  FD_TEST( fd_pack_delete_bam_bundle( pack, (fd_ed25519_sig_t const *)(void const *)&head_sig, head_seq, 1U )==1UL );
  FD_TEST( !fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) && !fd_pack_verify( pack, pack_verify_scratch ) );

  fd_pack_end_block( pack );
  fd_pack_set_initializer_bundles_ready( pack );
  fd_txn_e_t const * restored = fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL );
  FD_TEST( restored && candidate_test_txn_id( restored->txnp )==10001UL && !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

static void
test_pop_deferred_bam_bundle( void ) {
  FD_LOG_NOTICE(( "TEST POP DEFERRED BAM BUNDLE" ));
  ulong const TEN_MIB = 10UL*1024UL*1024UL;
  ulong two_valid[ 2 ] = { TEN_MIB, TEN_MIB };
  int flags = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY;
  fd_pack_t * pack = init_all_with_meta( 128UL, 2UL, 8UL, 48UL, 1 );
  fd_ed25519_sig_t got_sig, exp_sig0, exp_sig1;
  uint got_seq = 0U; ushort got_gen = 0U;

  /* Empty pack returns 0. */
  FD_TEST( !fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen ) );

  /* Fill block alloc cap past 80 MiB (4 x 20 MiB > 80 MB, leaving <20 MiB). */
  for( ulong k=0UL; k<4UL; k++ ) {
    insert_sys_alloc_bam( pack, 100UL+k, two_valid, 2UL, (uint)(1U+k), NULL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  }

  /* >16 live non-deferred bundles: bounded scan returns 0. */
  for( ulong k=0UL; k<24UL; k++ ) insert_bam_candidate_test( pack, 200UL+k, 1UL, (uint)(10U+k), 2U, "", "", 0 );
  FD_TEST( !fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen ) );
  fd_pack_end_block( pack );
  fd_pack_clear_all( pack );
  fd_pack_set_initializer_bundles_ready( pack );

  /* Re-fill block alloc cap after end_block + clear_all. */
  for( ulong k=0UL; k<4UL; k++ ) {
    insert_sys_alloc_bam( pack, 300UL+k, two_valid, 2UL, (uint)(50U+k), NULL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  }

  /* Defer a 2-txn BAM bundle (seq 70), a 1-txn BAM batch (seq 71), and a
     trailing live transfer (seq 72). */
  {
    fd_txn_e_t * slots[ 2 ];
    fd_txn_e_t * const * b = fd_pack_insert_bundle_init( pack, slots, 2UL );
    for( ulong j=0UL; j<2UL; j++ ) {
      make_sys_alloc_txn( b[ j ]->txnp, 400UL+j, 8U, two_valid, 2UL );
      b[ j ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
      b[ j ]->bam = (fd_txn_bam_t){ .seq_id=70U, .scheduler_gen=1U, .batch_idx=(uchar)j };
    }
    fd_memcpy( &exp_sig0, txnp_get_signatures( b[ 0 ]->txnp ), sizeof(fd_ed25519_sig_t) );
    ulong deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, b, 2UL, ULONG_MAX, FD_PACK_IB_TYPE_NONE, NULL, &deleted )>=0 );
  }
  insert_sys_alloc_bam( pack, 402UL, two_valid, 2UL, 71U, &exp_sig1 );
  insert_bam_candidate_test( pack, 403UL, 1UL, 72U, 0U, "", "", 0 );
  for( ulong i=0UL; i<2UL*FD_PACK_BUNDLE_SKIP_CNT; i++ ) {
    FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results ) );
  }
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  /* Deferred initializer bundle ahead of deferred BAM bundles must never
     be popped. */
  {
    fd_txn_e_t * slots[ 1 ];
    fd_txn_e_t * const * b = fd_pack_insert_bundle_init( pack, slots, 1UL );
    make_sys_alloc_txn( b[ 0 ]->txnp, 404UL, 8U, two_valid, 2UL );
    b[ 0 ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BAM;
    b[ 0 ]->bam = (fd_txn_bam_t){ .seq_id=69U, .scheduler_gen=1U };
    ulong deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, b, 1UL, ULONG_MAX, FD_PACK_IB_TYPE_BAM, NULL, &deleted )>=0 );
    for( ulong i=0UL; i<FD_PACK_BUNDLE_SKIP_CNT; i++ ) {
      FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results ) );
    }
  }

  /* Popping skips the deferred IB and returns oldest deferred 2-txn BAM
     bundle (seq 70) first, then seq 71 behind an undeferred IB, never
     popping the IB or live seq 72. */
  FD_TEST( fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen )==2UL );
  FD_TEST( got_seq==70U && got_gen==1U && !memcmp( got_sig, exp_sig0, sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  /* Replace the deferred IB with an undeferred IB at ordinal 0: pop still
     skips the IB and pops deferred seq 71. */
  insert_bam_candidate_test( pack, 405UL, 1UL, 73U, 0U, "", "", 1 );
  FD_TEST( fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen )==1UL );
  FD_TEST( got_seq==71U && got_gen==1U && !memcmp( got_sig, exp_sig1, sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  /* Only undeferred IB + live seq 72 remain: pop returns 0. */
  FD_TEST( !fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  /* Lookahead-deferred BAM bundle behind a conflict-blocked live head. */
  fd_pack_end_block( pack );
  fd_pack_clear_all( pack );
  fd_pack_set_initializer_bundles_ready( pack );
  for( ulong k=0UL; k<4UL; k++ ) {
    insert_sys_alloc_bam( pack, 500UL+k, two_valid, 2UL, (uint)(80U+k), NULL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  }
  /* Occupy bank 0 with account "A" so live head (seq 90, writes "A") is
     conflict-blocked while lookahead tries and defers seq 91 behind it. */
  insert_bam_candidate_test( pack, 600UL, 1UL, 89U, 0U, "A", "", 0 );
  FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
  insert_bam_candidate_test( pack, 601UL, 1UL, 90U, 0U, "A", "", 0 );
  insert_sys_alloc_bam( pack, 602UL, two_valid, 2UL, 91U, &exp_sig0 );
  ulong ready_calls = 0UL;
  test_lookahead_ready_t ready = { .barrier_id=ULONG_MAX, .multi_id=ULONG_MAX, .multi_cnt=1UL, .calls=&ready_calls };
  for( ulong i=0UL; i<FD_PACK_BUNDLE_SKIP_CNT; i++ ) {
    ulong hint = 0UL;
    FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
    FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 1UL,
                  flags | FD_PACK_SCHEDULE_BAM_READY, hint, test_lookahead_ready, &ready, outcome.results ) );
  }
  FD_TEST( fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen )==1UL );
  FD_TEST( got_seq==91U && got_gen==1U && !memcmp( got_sig, exp_sig0, sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( !fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen ) );
  FD_TEST( fd_pack_avail_txn_cnt( pack )==1UL && !fd_pack_verify( pack, pack_verify_scratch ) );

  /* Unconditional O(1) scan bound: >21 deferred non-BAM bundles ahead of
     a deferred BAM bundle stop at the scan limit rather than walking O(N). */
  fd_pack_end_block( pack );
  fd_pack_clear_all( pack );
  fd_pack_set_initializer_bundles_ready( pack );
  for( ulong k=0UL; k<4UL; k++ ) {
    insert_sys_alloc_bam( pack, 700UL+k, two_valid, 2UL, (uint)(110U+k), NULL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  }
  for( ulong k=0UL; k<24UL; k++ ) {
    fd_txn_e_t * slots[ 1 ];
    fd_txn_e_t * const * b = fd_pack_insert_bundle_init( pack, slots, 1UL );
    make_sys_alloc_txn( b[ 0 ]->txnp, 800UL+k, 8U, two_valid, 2UL );
    b[ 0 ]->txnp->source_tpu = FD_TXN_M_TPU_SOURCE_BUNDLE;
    ulong deleted;
    FD_TEST( fd_pack_insert_bundle_fini( pack, b, 1UL, ULONG_MAX, FD_PACK_IB_TYPE_NONE, NULL, &deleted )>=0 );
  }
  for( ulong i=0UL; i<24UL*FD_PACK_BUNDLE_SKIP_CNT; i++ ) {
    FD_TEST( !fd_pack_schedule_next_microblock( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                               FD_PACK_SCHEDULE_BUNDLE, outcome.results ) );
  }
  insert_sys_alloc_bam( pack, 850UL, two_valid, 2UL, 150U, &exp_sig0 );
  for( ulong i=0UL; i<FD_PACK_BUNDLE_SKIP_CNT; i++ ) {
    FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results ) );
  }
  FD_TEST( !fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );
  /* The same deferred BAM bundle is popped once nothing is ahead of it. */
  FD_TEST( fd_pack_delete_non_bam_bundles( pack )==24UL );
  FD_TEST( fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen )==1UL );
  FD_TEST( got_seq==150U && !memcmp( got_sig, exp_sig0, sizeof(fd_ed25519_sig_t) ) );
  FD_TEST( !fd_pack_verify( pack, pack_verify_scratch ) );

  fd_pack_delete( fd_pack_leave( pack ) );
}

/* fd_pack_bam_needs_room: pending bundles past half the depth, or all
   pending transactions past the depth, each on its own. */
static void
test_bam_needs_room( void ) {
  FD_LOG_NOTICE(( "TEST BAM NEEDS ROOM" ));
  fd_pack_t * pack = init_all_with_meta( 16UL, 2UL, 8UL, 48UL, 1 );
  FD_TEST( !fd_pack_bam_needs_room( pack, 5UL ) );
  for( ulong k=0UL; k<4UL; k++ ) insert_bam_candidate_test( pack, 900UL+k, 1UL, 2000U, 0U, "", "", 0 );
  FD_TEST( !fd_pack_bam_needs_room( pack, 4UL ) && fd_pack_bam_needs_room( pack, 5UL ) );
  fd_pack_delete( fd_pack_leave( pack ) );

  pack = init_all_with_meta( 16UL, 2UL, 8UL, 48UL, 1 );
  for( ulong k=0UL; k<12UL; k++ ) {
    fd_txn_e_t * txn = fd_pack_insert_txn_init( pack );
    make_transaction1( txn->txnp, 910UL+k, 2000U, 32U, 5.0, "Y", "", NULL, NULL );
    ulong deleted;
    FD_TEST( fd_pack_insert_txn_fini( pack, txn, 1000UL, &deleted )>=0 );
  }
  FD_TEST( !fd_pack_bam_needs_room( pack, 4UL ) && fd_pack_bam_needs_room( pack, 5UL ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

/* Popping a deferred bundle invalidates a bundle hint taken before it,
   like the other pack mutations in test_bam_candidate_hint_lifetime. */
static void
test_pop_deferred_invalidates_hint( void ) {
  FD_LOG_NOTICE(( "TEST POP DEFERRED INVALIDATES HINT" ));
  ulong const TEN_MIB = 10UL*1024UL*1024UL;
  ulong two_valid[ 2 ] = { TEN_MIB, TEN_MIB };
  int flags = FD_PACK_SCHEDULE_BUNDLE | FD_PACK_SCHEDULE_BAM_ONLY;
  fd_pack_t * pack = init_all_with_meta( 128UL, 2UL, 8UL, 48UL, 1 );

  /* Leave <20 MiB of block allocation, then defer a 20 MiB batch. */
  for( ulong k=0UL; k<4UL; k++ ) {
    insert_sys_alloc_bam( pack, 920UL+k, two_valid, 2UL, (uint)(1U+k), NULL );
    FD_TEST( schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results )==1UL );
    FD_TEST( fd_pack_microblock_complete( pack, 0UL )==1 );
  }
  insert_sys_alloc_bam( pack, 924UL, two_valid, 2UL, 5U, NULL );
  for( ulong i=0UL; i<FD_PACK_BUNDLE_SKIP_CNT; i++ ) {
    FD_TEST( !schedule_slot_ready_bam( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL, flags, outcome.results ) );
  }
  insert_bam_candidate_test( pack, 925UL, 1UL, 2000U, 0U, "X", "", 0 );

  ulong hint;
  fd_txn_e_t const * candidate = fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL );
  FD_TEST( candidate && candidate_test_txn_id( candidate->txnp )==925UL );
  fd_ed25519_sig_t got_sig;
  uint got_seq = 0U; ushort got_gen = 0U;
  FD_TEST( fd_pack_pop_deferred_bam_bundle( pack, &got_sig, &got_seq, &got_gen )==1UL && got_seq==5U );
  int ready_flags = flags | FD_PACK_SCHEDULE_BAM_READY;
  FD_TEST( !fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                                              ready_flags, hint, NULL, NULL, outcome.results ) );
  FD_TEST( fd_pack_peek_bundle_candidate( pack, 1, &hint, NULL ) );
  FD_TEST( fd_pack_schedule_next_microblock_with_bundle_hint( pack, FD_PACK_TEST_MAX_COST_PER_BLOCK, 0UL,
                                                             ready_flags, hint, NULL, NULL, outcome.results )==1UL );
  FD_TEST( candidate_test_txn_id( outcome.results[ 0 ].txnp )==925UL && !fd_pack_verify( pack, pack_verify_scratch ) );
  fd_pack_delete( fd_pack_leave( pack ) );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  rng = fd_rng_join( fd_rng_new( _rng, 0U, 0UL ) );
  fd_metrics_register( (ulong *)fd_metrics_new( metrics_scratch, 0UL ) );

  extra_verify = fd_env_strip_cmdline_contains( &argc, &argv, "--extra-verify" );

  test_reserved_bundle_permissions();
  test_reserved_bundle_delete();
  test_reserved_fee_payer_and_program_locks();
  test_duplicate_sig_delete_across_groups();
  test_bam_nonrevert_seq_conflict_order();
  test_bam_candidate_initializer_states();
  test_bam_only_schedule_filters_non_bam_work();
  test_initializer_bundle_mode_selection();
  test_bam_initializer_strict();
  test_bam_secondary_account_locks();
  test_bam_secondary_fee_payer_and_nonce_locks();
  test_bam_secondary_fifo_head();
  test_bam_secondary_capacity_deferral();
  test_bam_outside_pre_rotation_bundles();
  test_bam_conflict_lookahead();
  test_bam_lookahead_depth();
  test_bam_lookahead_permissions();
  test_bam_lookahead_bucket_collision();
  test_bundle_ordinal_rebase();
  test_bundle_ordinal_rebase_group_boundaries();
  test_bundle_ordinal_rebase_block_engine_with_bam( 0 );
  test_bundle_ordinal_rebase_block_engine_with_bam( 1 );
  test_bundle_ordinal_renumber_without_bam();
  test_bundle_ordinal_rebase_first_bam_insert();
  test_bundle_ordinal_rebase_initializer_replacement();
  test_deferred_initializer_suppresses_meta();
  test_deferred_slot_rollover();
  test_deferred_slot_rollover_without_bam();
  test_deferred_bundle_skip_count();
  test_deferred_pre_rotation_not_counted();
  test_bam_candidate_hint_lifetime();

  /* Generic bundle/initializer-pack regressions */
  test_bundle_account_conflicts();
  test_initializer_bundle_state_machine();
  test_bundle_metadata_persistence();
  test_rejected_bundle_replaces_singleton_nonce();
  test_bundle_reject_txn_idx();
  test_non_bam_nonce_matches_upstream();
  test_bam_nonce_exemptions();
  test_bam_copy_of_nonce_txn_verifies();
  test_alloc_cost_model();
  test_bam_alloc_stall_regression();
  test_pop_deferred_bam_bundle();
  test_pop_deferred_invalidates_hint();
  test_bam_needs_room();

  fd_rng_delete( fd_rng_leave( rng ) );

  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
