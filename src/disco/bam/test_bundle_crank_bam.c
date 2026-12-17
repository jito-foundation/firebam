/* FireBAM bundle crank tests.  test_bundle_crank.c is included verbatim
   so these tests share its fixtures and base58 address constants; its
   main is renamed and not run here. */

#define main test_bundle_crank_upstream_main
int test_bundle_crank_upstream_main( int argc, char ** argv );
#include "../bundle/test_bundle_crank.c"
#undef main

/* The validator payout config (jito-programs#174) is an optional
   account of the initialize tip distribution account instruction.  The
   crank points the instruction at it when it exists, and otherwise
   passes the tip distribution program's own id, which is how Anchor
   spells "this optional account was not provided" and which makes the
   program fall back to the payout terms in the instruction data. */
static void
test_optional_payout_config( void ) {
  fd_bundle_crank_gen_t g[1];
  fd_bundle_crank_gen_init( g, _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7,
                              _T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt,
                              _3iPuTgpWaaC6jYEY7kd993QBthGsQTK3yPCrNJyPMhCD,
                              _GZctHpWXmsZC1YHACTGGcHhYxjdRqQvTpYkb9LMvxDib, "NONE", 0UL );

  fd_acct_addr_t tip_payment_config[1], tip_receiver[1], payout_config[1];
  fd_bundle_crank_get_addresses( g, 740UL, tip_payment_config, tip_receiver, payout_config );
  /* The payout config is seeded by the vote account alone, so unlike
     the tip receiver it does not move with the epoch. */
  fd_acct_addr_t payout_config_741[1];
  fd_bundle_crank_get_addresses( g, 741UL, tip_payment_config, tip_receiver, payout_config_741 );
  FD_TEST( fd_memeq( payout_config, payout_config_741, 32UL ) );
  FD_TEST( !fd_memeq( payout_config, tip_receiver, 32UL ) );

  for( int exists=0; exists<2; exists++ ) {
    fd_bundle_crank_tip_payment_config_t old[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
    fd_memcpy( old->tip_receiver,  _GiLHMES95axFbFX7ogCTwL6QQ1uqspajz9SHMpt5dCGh, 32UL );
    fd_memcpy( old->block_builder, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY, 32UL );
    old->commission_pct = 5UL;

    /* The tip receiver does not exist, so this is a create crank. */
    fd_acct_addr_t uncreated[1] = {{{ 0 }}};
    fd_acct_addr_t const * payout_owner = exists ? _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7 : uncreated;

    uchar payload[FD_TXN_MTU];
    uchar txn_buf[FD_TXN_MAX_SZ] __attribute__((aligned(8)));
    fd_txn_t * txn = (fd_txn_t *)txn_buf;
    ulong sz = crank_generate_and_test( g, old, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY,
        _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, uncreated, payout_owner, 740UL, 5UL, payload, txn );
    FD_TEST( sz==FD_BUNDLE_CRANK_3_SZ );

    /* The payout config is always in the account list, so the
       transaction keeps a fixed size either way. */
    fd_acct_addr_t const * addr = fd_txn_get_acct_addrs( txn, payload );
    FD_TEST( fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_ALL )==22UL );
    FD_TEST( fd_memeq( addr+21, payout_config, 32UL ) );
    FD_TEST( !fd_txn_is_writable( txn, 21 ) && !fd_txn_is_signer( txn, 21 ) );

    /* Instruction 1 is the initialize, whose last account is either the
       payout config or the program id. */
    FD_TEST( txn->instr[1].acct_cnt==6U );
    uchar last = payload[ txn->instr[1].acct_off+5UL ];
    FD_TEST( last==(exists ? 21 : 20) );
    FD_TEST( fd_memeq( addr+last, exists ? payout_config : _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7, 32UL ) );
    FD_TEST( payload[ FD_BUNDLE_CRANK_PAYOUT_CFG_IDX_OFFSET ]==last );

    /* The payout terms stay in the instruction data; the program just
       ignores them when it has the config. */
    FD_TEST( txn->instr[1].data_sz==43U );
  }

  /* The previous leader controls the old tip receiver and old block
     builder, so it can point either at the payout config.  That must
     not produce a duplicate account, and it must not land either of
     them on a read only index: the tip payment program declares every
     account below #[account(mut)], so a read only one fails the whole
     crank with ConstraintMut.  check_duplicates covers the pre-existing
     accounts; this covers the one the payout config adds, for both
     cranks. */
  fd_rng_t _rng[1];
  fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, 2U, 5UL ) );
  for( int which=0; which<2; which++ ) {
    for( int swap3=0; swap3<2; swap3++ ) {
      for( int exists=0; exists<2; exists++ ) {
        fd_bundle_crank_tip_payment_config_t old[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
        fd_memcpy( old->tip_receiver,  which ? payout_config->b : _GiLHMES95axFbFX7ogCTwL6QQ1uqspajz9SHMpt5dCGh->b, 32UL );
        fd_memcpy( old->block_builder, which ? _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY->b : payout_config->b, 32UL );
        old->commission_pct = 5UL;

        fd_acct_addr_t uncreated[1] = {{{ 0 }}};
        fd_acct_addr_t const * tr_owner     = swap3  ? uncreated : _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7;
        fd_acct_addr_t const * payout_owner = exists ? _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7 : uncreated;

        uchar payload[FD_TXN_MTU];
        uchar txn_buf[FD_TXN_MAX_SZ] __attribute__((aligned(8)));
        fd_txn_t * txn = (fd_txn_t *)txn_buf;
        ulong sz = crank_generate_and_test( g, old, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY,
            _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, tr_owner, payout_owner, 740UL, 5UL, payload, txn );
        FD_TEST( sz==(swap3 ? FD_BUNDLE_CRANK_3_SZ : FD_BUNDLE_CRANK_2_SZ) );

        fd_acct_addr_t const * addr = fd_txn_get_acct_addrs( txn, payload );
        fd_chkdup_t chkdup[1];
        fd_chkdup_join( fd_chkdup_new( chkdup, rng ) );
        FD_TEST( !fd_chkdup_check( chkdup, addr, fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_ALL ), NULL, 0UL ) );

        /* Every account slot that takes an attacker influenced index.
           change_tip_receiver is instruction 2 in crank3 and 1 in
           crank2; change_block_builder follows it.  Slot 1 of
           change_tip_receiver is old_tip_receiver, slot 3 is
           block_builder, and slot 2 of change_block_builder is
           old_block_builder.  All three are #[account(mut)]. */
        ulong ctr = swap3 ? 2UL : 1UL;
        ulong cbb = swap3 ? 3UL : 2UL;
        FD_TEST( fd_txn_is_writable( txn, payload[ txn->instr[ctr].acct_off+1UL ] ) );
        FD_TEST( fd_txn_is_writable( txn, payload[ txn->instr[ctr].acct_off+3UL ] ) );
        FD_TEST( fd_txn_is_writable( txn, payload[ txn->instr[cbb].acct_off+2UL ] ) );
      }
    }
  }
  fd_rng_delete( fd_rng_leave( rng ) );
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

  fd_acct_addr_t tip_payment_config[1], tip_receiver[1], payout_config[1];
  fd_bundle_crank_get_addresses( g, 740UL, tip_payment_config, tip_receiver, payout_config );

  fd_rng_t _rng[1];
  fd_rng_t * rng = fd_rng_join( fd_rng_new( _rng, 3U, 7UL ) );

  /* collide: bit 0 old tip receiver, bit 1 old block builder */
  for( int collide=0; collide<4; collide++ ) {
    for( int exists=0; exists<2; exists++ ) {
      fd_bundle_crank_tip_payment_config_t old[1] = {{ .discriminator = 0x82ccfa1ee0aa0c9bUL }};
      fd_memcpy( old->tip_receiver,  (collide&1) ? payout_config->b : _GiLHMES95axFbFX7ogCTwL6QQ1uqspajz9SHMpt5dCGh->b, 32UL );
      fd_memcpy( old->block_builder, (collide&2) ? payout_config->b : _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY->b,  32UL );
      old->commission_pct = 5UL;

      fd_acct_addr_t uncreated[1] = {{{ 0 }}}; /* tip receiver absent => crank3 */
      fd_acct_addr_t const * payout_owner = exists ? _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7 : uncreated;

      uchar payload[FD_TXN_MTU];
      uchar txn_buf[FD_TXN_MAX_SZ] __attribute__((aligned(8)));
      fd_txn_t * txn = (fd_txn_t *)txn_buf;
      ulong sz = crank_generate_and_test( g, old, _feeywn2ffX8DivmRvBJ9i9YZnss7WBouTmujfQcEdeY,
          _GwHH8ciFhR8vejWCqmg8FWZUCNtubPY2esALvy5tBvji, uncreated, payout_owner, 740UL, 5UL, payload, txn );
      FD_TEST( sz==FD_BUNDLE_CRANK_3_SZ );

      fd_acct_addr_t const * addr = fd_txn_get_acct_addrs( txn, payload );

      /* Every slot that takes an attacker influenced index, all three
         of them #[account(mut)]: change_tip_receiver's old_tip_receiver
         and block_builder, and change_block_builder's
         old_block_builder. */
      uchar otr = payload[ txn->instr[2].acct_off + 1UL ];
      uchar ctr_bb = payload[ txn->instr[2].acct_off + 3UL ];
      uchar obb = payload[ txn->instr[3].acct_off + 2UL ];
      FD_TEST( fd_txn_is_writable( txn, otr ) );
      FD_TEST( fd_txn_is_writable( txn, ctr_bb ) );
      FD_TEST( fd_txn_is_writable( txn, obb ) );
      FD_TEST( fd_memeq( addr+otr, old->tip_receiver, 32UL ) );
      /* When both collided they are the same account and share a slot. */
      if( collide!=3 ) FD_TEST( fd_memeq( addr+obb, old->block_builder, 32UL ) );

      /* The initialize instruction still points at the right address:
         the real config when it exists, else the program's own id. */
      uchar pay = payload[ txn->instr[1].acct_off + 5UL ];
      FD_TEST( fd_memeq( addr+pay, exists ? payout_config->b
                                          : _4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7->b, 32UL ) );
      FD_TEST( payload[ FD_BUNDLE_CRANK_PAYOUT_CFG_IDX_OFFSET ]==pay );

      fd_chkdup_t chkdup[1];
      fd_chkdup_join( fd_chkdup_new( chkdup, rng ) );
      FD_TEST( !fd_chkdup_check( chkdup, addr, fd_txn_account_cnt( txn, FD_TXN_ACCT_CAT_ALL ), NULL, 0UL ) );
    }
  }
  fd_rng_delete( fd_rng_leave( rng ) );

  /* The generator derives the payout config once in _init, so a
     perturbed run must not corrupt it for later slots. */
  fd_acct_addr_t payout_after[1];
  fd_bundle_crank_get_addresses( g, 740UL, tip_payment_config, tip_receiver, payout_after );
  FD_TEST( fd_memeq( payout_config, payout_after, 32UL ) );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );

  test_optional_payout_config();
  test_payout_config_collision();

  FD_LOG_NOTICE(( "pass" ));

  fd_halt();
  return 0;
}
