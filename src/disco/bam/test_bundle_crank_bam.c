/* FireBAM bundle crank tests.  test_bundle_crank.c is included verbatim
   so these tests share its fixtures and base58 address constants; its
   main is renamed and not run here. */

#define main test_bundle_crank_upstream_main
int test_bundle_crank_upstream_main( int argc, char ** argv );
#include "../bundle/test_bundle_crank.c"
#undef main

FD_STATIC_ASSERT( offsetof(fd_bundle_crank_3_t, init_tip_distribution_acct.acct_idx[5] )==FD_BUNDLE_CRANK_PAYOUT_CFG_IDX_OFFSET, crank );

/* The validator payout config (jito-programs#174) is a required account
   of the initialize tip distribution account instruction: the program
   takes the Merkle root upload authority and the validator commission
   from it and ignores the instruction arguments.  The crank therefore
   always passes it. */
static void
test_payout_config_always_passed( void ) {
  fd_bundle_crank_gen_t g[1];
  fd_bundle_crank_gen_init( g, _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7,
                              _T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt,
                              _3iPuTgpWaaC6jYEY7kd993QBthGsQTK3yPCrNJyPMhCD,
                              _GZctHpWXmsZC1YHACTGGcHhYxjdRqQvTpYkb9LMvxDib, "NONE", 0UL );

  fd_acct_addr_t tip_payment_config[1], tip_receiver[1];
  fd_bundle_crank_get_addresses( g, 740UL, tip_payment_config, tip_receiver );

  fd_acct_addr_t payout_config[1];
  memcpy( payout_config->b, g->validator_payout_config, 32UL );
  FD_TEST( !fd_memeq( payout_config, tip_receiver, 32UL ) );

  /* Known answer: mainnet vote J1to5.. has a live payout config. */
  do {
    fd_acct_addr_t vote[1], expected[1];
    FD_TEST( fd_base58_decode_32( "J1to5o1Q7W7Y2Q7zpETTezv3DyzPMHKDg66X2nZPMr4X", vote->b     ) );
    FD_TEST( fd_base58_decode_32( "F4spYvM91EAdADEWvrabjtxMT4PBiysrG3RjUeATawMa", expected->b ) );
    fd_bundle_crank_gen_t k[1];
    fd_bundle_crank_gen_init( k, _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7, _T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt,
                              vote, _GZctHpWXmsZC1YHACTGGcHhYxjdRqQvTpYkb9LMvxDib, "NONE", 0UL );
    FD_TEST( fd_memeq( k->validator_payout_config, expected->b, 32UL ) );
  } while(0);

  /* The payout config is seeded by the vote account alone, so unlike
     the tip receiver it does not move with the epoch. */
  fd_bundle_crank_get_addresses( g, 741UL, tip_payment_config, tip_receiver );
  FD_TEST( fd_memeq( payout_config->b, g->validator_payout_config, 32UL ) );

  fd_bundle_crank_tip_payment_config_t old[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
  fd_memcpy( old->tip_receiver,  _GiLHMES95axFbFX7ogCTwL6QQ1uqspajz9SHMpt5dCGh, 32UL );
  fd_memcpy( old->block_builder, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY, 32UL );
  old->commission_pct = 5UL;

  /* The tip receiver does not exist, so this is a create crank. */
  fd_acct_addr_t uncreated[1] = {{{ 0 }}};
  uchar payload[FD_TXN_MTU];
  uchar txn_buf[FD_TXN_MAX_SZ] __attribute__((aligned(8)));
  fd_txn_t * txn = (fd_txn_t *)txn_buf;
  ulong sz = crank_generate_and_test( g, old, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY,
      _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, uncreated, 740UL, 5UL, payload, txn );
  FD_TEST( sz==FD_BUNDLE_CRANK_3_SZ );

  fd_acct_addr_t const * addr = fd_txn_get_acct_addrs( txn, payload );
  FD_TEST( fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_ALL )==22UL );
  FD_TEST( fd_memeq( addr+21, payout_config, 32UL ) );
  FD_TEST( !fd_txn_is_writable( txn, 21 ) && !fd_txn_is_signer( txn, 21 ) );

  /* Instruction 1 is the initialize, whose last account is the config. */
  FD_TEST( txn->instr[1].acct_cnt==6U );
  uchar last = payload[ txn->instr[1].acct_off+5UL ];
  FD_TEST( last==21 );
  FD_TEST( fd_memeq( addr+last, payout_config, 32UL ) );
  FD_TEST( payload[ FD_BUNDLE_CRANK_PAYOUT_CFG_IDX_OFFSET ]==last );

  /* The payout terms stay in the instruction data; the program just
     ignores them. */
  FD_TEST( txn->instr[1].data_sz==43U );
}

/* change_tip_receiver is permissionless and only rejects program,
   sysvar and config owned receivers, so the previous leader can point
   the old tip receiver or old block builder at our payout config PDA
   before our slot.  Both are #[account(mut)] on chain, so they must
   land on writable indices; the payout config's own slot (21) is read
   only, and using it there would fail the whole crank with
   ConstraintMut and cost us every bundle in the slot. */
static void
test_payout_config_collision( void ) {
  fd_bundle_crank_gen_t g[1];
  fd_bundle_crank_gen_init( g, _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7,
                              _T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt,
                              _3iPuTgpWaaC6jYEY7kd993QBthGsQTK3yPCrNJyPMhCD,
                              _GZctHpWXmsZC1YHACTGGcHhYxjdRqQvTpYkb9LMvxDib, "NONE", 0UL );

  fd_acct_addr_t tip_payment_config[1], tip_receiver[1];
  fd_bundle_crank_get_addresses( g, 740UL, tip_payment_config, tip_receiver );
  fd_acct_addr_t payout_config[1];
  memcpy( payout_config->b, g->validator_payout_config, 32UL );

  /* The filler the crank parks in account 21 when the address moved to
     a writable slot.  An attacker naming it must not create a
     duplicate either, so it is derived from both old keys. */
  fd_acct_addr_t filler[1];
  memset( filler->b, 0xDD, 32UL );

  fd_rng_t _rng[1];
  fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, 3U, 7UL ) );

  for( int collide=0; collide<4; collide++ ) {
    for( int other=0; other<2+2*256; other++ ) {
      fd_acct_addr_t probe[1];
      fd_acct_addr_t const * plain_tr = _GiLHMES95axFbFX7ogCTwL6QQ1uqspajz9SHMpt5dCGh;
      fd_acct_addr_t const * plain_bb = _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY;
      if( other==1 ) { plain_tr = filler; plain_bb = filler; }
      else if( other>=2 ) {
        /* 0xDD..DD with byte 0 or byte 1 swept over every value */
        fd_memcpy( probe->b, filler->b, 32UL );
        probe->b[ (other-2)/256 ] = (uchar)((other-2)%256);
        plain_tr = probe; plain_bb = probe;
      }

      fd_bundle_crank_tip_payment_config_t old[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
      fd_memcpy( old->tip_receiver,  (collide&1) ? payout_config->b : plain_tr->b, 32UL );
      fd_memcpy( old->block_builder, (collide&2) ? payout_config->b : plain_bb->b, 32UL );
      old->commission_pct = 5UL;

      fd_acct_addr_t uncreated[1] = {{{ 0 }}}; /* tip receiver absent => crank3 */

      uchar payload[FD_TXN_MTU];
      uchar txn_buf[FD_TXN_MAX_SZ] __attribute__((aligned(8)));
      fd_txn_t * txn = (fd_txn_t *)txn_buf;
      ulong sz = crank_generate_and_test( g, old, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY,
          _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, uncreated, 740UL, 5UL, payload, txn );
      FD_TEST( sz==FD_BUNDLE_CRANK_3_SZ );

      fd_acct_addr_t const * addr = fd_txn_get_acct_addrs( txn, payload );

      /* Every slot that takes an attacker influenced index, all three
         of them #[account(mut)]: change_tip_receiver's old_tip_receiver
         and block_builder, and change_block_builder's
         old_block_builder. */
      uchar otr    = payload[ txn->instr[2].acct_off + 1UL ];
      uchar ctr_bb = payload[ txn->instr[2].acct_off + 3UL ];
      uchar obb    = payload[ txn->instr[3].acct_off + 2UL ];
      FD_TEST( fd_txn_is_writable( txn, otr    ) );
      FD_TEST( fd_txn_is_writable( txn, ctr_bb ) );
      FD_TEST( fd_txn_is_writable( txn, obb    ) );
      FD_TEST( fd_memeq( addr+otr, old->tip_receiver, 32UL ) );
      /* When both collided they are the same account and share a slot. */
      if( collide!=3 ) FD_TEST( fd_memeq( addr+obb, old->block_builder, 32UL ) );

      /* The initialize instruction always reaches the real config. */
      uchar pay = payload[ txn->instr[1].acct_off + 5UL ];
      FD_TEST( fd_memeq( addr+pay, payout_config->b, 32UL ) );
      FD_TEST( payload[ FD_BUNDLE_CRANK_PAYOUT_CFG_IDX_OFFSET ]==pay );

      fd_chkdup_t chkdup[1];
      fd_chkdup_join( fd_chkdup_new( chkdup, rng ) );
      FD_TEST( !fd_chkdup_check( chkdup, addr, fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_ALL ), NULL, 0UL ) );
    }
  }

  do {
    uchar payload[FD_TXN_MTU];
    uchar txn_buf[FD_TXN_MAX_SZ] __attribute__((aligned(8)));
    fd_txn_t * txn = (fd_txn_t *)txn_buf;
    fd_acct_addr_t uncreated[1] = {{{ 0 }}};

    fd_bundle_crank_tip_payment_config_t aliased[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
    fd_memcpy( aliased->tip_receiver,  payout_config->b, 32UL );
    fd_memcpy( aliased->block_builder, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY, 32UL );
    aliased->commission_pct = 5UL;
    FD_TEST( FD_BUNDLE_CRANK_3_SZ==crank_generate_and_test( g, aliased, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY,
        _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, uncreated, 740UL, 5UL, payload, txn ) );
    FD_TEST( payload[ FD_BUNDLE_CRANK_PAYOUT_CFG_IDX_OFFSET ]==11 );

    fd_bundle_crank_tip_payment_config_t plain[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
    fd_memcpy( plain->tip_receiver,  _GiLHMES95axFbFX7ogCTwL6QQ1uqspajz9SHMpt5dCGh, 32UL );
    fd_memcpy( plain->block_builder, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY, 32UL );
    plain->commission_pct = 5UL;
    ulong sz = crank_generate_and_test( g, plain, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY,
        _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, uncreated, 740UL, 5UL, payload, txn );
    FD_TEST( sz==FD_BUNDLE_CRANK_3_SZ );
    fd_acct_addr_t const * addr = fd_txn_get_acct_addrs( txn, payload );
    uchar pay = payload[ txn->instr[1].acct_off + 5UL ];
    FD_TEST( pay==21 );
    FD_TEST( fd_memeq( addr+pay, payout_config->b, 32UL ) );
    FD_TEST( fd_memeq( addr+21,  payout_config->b, 32UL ) );
  } while( 0 );

  do {
    uchar payload[FD_TXN_MTU];
    uchar txn_buf[FD_TXN_MAX_SZ] __attribute__((aligned(8)));
    fd_txn_t * txn = (fd_txn_t *)txn_buf;
    fd_acct_addr_t uncreated[1] = {{{ 0 }}};
    fd_bundle_crank_tip_payment_config_t old[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
    fd_memcpy( old->tip_receiver,  _GiLHMES95axFbFX7ogCTwL6QQ1uqspajz9SHMpt5dCGh, 32UL );
    fd_memcpy( old->block_builder, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY, 32UL );
    old->commission_pct = 5UL;
    FD_TEST( ULONG_MAX==fd_bundle_crank_generate( g, old, payout_config,
        _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, uncreated, 740UL, 5UL, payload, txn ) );
  } while( 0 );

  fd_rng_delete( fd_rng_leave( rng ) );

  /* The generator derives the payout config once in _init, so a
     perturbed run must not corrupt it for later slots. */
  FD_TEST( fd_memeq( payout_config->b, g->validator_payout_config, 32UL ) );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  test_payout_config_always_passed();
  test_payout_config_collision();

  FD_LOG_NOTICE(( "pass" ));

  fd_halt();
  return 0;
}
