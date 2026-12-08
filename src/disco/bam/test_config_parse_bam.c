/* FireBAM config parse tests.  These need no fixture from
   test_config_parse.c (whose main falls off its end, so it cannot be
   included under a renamed main). */

#include "../../app/shared/fd_config_private.h"
#include "../../ballet/toml/fd_toml.h"
#include "fd_bam_types.h"
#include <sys/wait.h>
#include <unistd.h>

extern uchar const firedancer_default_config[];
extern ulong const firedancer_default_config_sz;

static char const cfg_str_bam[] =
  "[development.bundle]\n"
  "  buffer_size_kib = 111\n"
  "  ssl_heap_size_mib = 64\n"
  "  ssl_key_log_file = \"/tmp/bundle.keys\"\n"
  "[development.bam]\n"
  "  buffer_size_kib = 222\n"
  "  ssl_key_log_file = \"/tmp/bam.keys\"\n"
  "  dump_bam_txns = true\n"
  "  dump_bam_slot_first_txn = true\n";

static char const cfg_str_bam_invalid[] =
  "[tiles.bam]\n"
  "  dump_bam_txns = true\n";

/* Exit status of fd_config_validate on config in a child */
static int
test_bam_config_validate_exit_status( config_t const * config ) {
  pid_t pid = fork();
  FD_TEST( pid>=0 );
  if( !pid ) {
    fd_log_level_core_set( 8 );
    fd_config_validate( config );
    _exit( 0 );
  }
  int status;
  FD_TEST( waitpid( pid, &status, 0 )==pid );
  FD_TEST( WIFEXITED( status ) );
  return WEXITSTATUS( status );
}

static void
test_bam_config( void ) {
  static uchar    pod_mem[ 1UL<<16 ];
  static uchar    scratch[ 4096 ];
  static config_t config[1];
  uchar * pod;

  /* BAM development settings should be distinct from bundle settings */

  memset( config, 0, sizeof(config_t) );
  pod = fd_pod_join( fd_pod_new( pod_mem, sizeof(pod_mem) ) );
  FD_TEST( fd_toml_parse( cfg_str_bam, sizeof(cfg_str_bam)-1, pod, scratch, sizeof(scratch), NULL ) == FD_TOML_SUCCESS );
  FD_TEST( fd_config_extract_pod( pod, config ) == config );

  FD_TEST( config->development.bundle.buffer_size_kib == 111U );
  FD_TEST( 0==strcmp( config->development.bundle.ssl_key_log_file, "/tmp/bundle.keys" ) );

  FD_TEST( config->bam.development.buffer_size_kib == 222U );
  FD_TEST( 0==strcmp( config->bam.development.ssl_key_log_file, "/tmp/bam.keys" ) );
  FD_TEST( config->bam.development.dump_bam_txns );
  FD_TEST( config->bam.development.dump_bam_slot_first_txn );

  /* BAM dump controls were moved out of [tiles.bam] */

  memset( config, 0, sizeof(config_t) );
  pod = fd_pod_join( fd_pod_new( pod_mem, sizeof(pod_mem) ) );
  FD_TEST( fd_toml_parse( cfg_str_bam_invalid, sizeof(cfg_str_bam_invalid)-1, pod, scratch, sizeof(scratch), NULL ) == FD_TOML_SUCCESS );
  FD_TEST( !fd_config_extract_pod( pod, config ) );

  /* BAM defaults: the gRPC buffer is at its floor, and the default
     config validates with BAM enabled. */

  memset( config, 0, sizeof(config_t) );
  pod = fd_pod_join( fd_pod_new( pod_mem, sizeof(pod_mem) ) );
  FD_TEST( fd_toml_parse( firedancer_default_config, firedancer_default_config_sz, pod, scratch, sizeof(scratch), NULL ) == FD_TOML_SUCCESS );
  FD_TEST( fd_config_extract_pod( pod, config ) == config );
  FD_TEST( ((ulong)config->bam.development.buffer_size_kib<<10)==FD_BAM_GRPC_MIN_BUF_SZ );
  config->bam.tiles.enabled = 1;
  fd_config_validate( config );

  /* BAM runs the bundle tip crank, whose initializer bundle stays
     pending until execle rebates its result, so like bundles it needs
     consumed CU rebates. */
  config->tiles.pack.use_consumed_cus = 0;
  FD_TEST( test_bam_config_validate_exit_status( config )==1 );
  config->bam.tiles.enabled = 0;
  FD_TEST( test_bam_config_validate_exit_status( config )==0 );
}

int
main( int     argc,
      char ** argv ) {
  fd_boot( &argc, &argv );
  test_bam_config();
  FD_LOG_NOTICE(( "pass" ));
  fd_halt();
  return 0;
}
