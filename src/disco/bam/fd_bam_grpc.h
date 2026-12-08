#ifndef HEADER_fd_src_disco_bam_fd_bam_grpc_h
#define HEADER_fd_src_disco_bam_fd_bam_grpc_h

/* fd_pb_gen front ends for fd_grpc_client, which takes serialized
   Protobuf.  The same send conditions are checked before encoding, and
   a message fails to encode past the client's buffer. */

#include "../../waltz/grpc/fd_grpc_client_private.h"
#include "../../ballet/pb/fd_pb_gen.h"

/* BAM requests carry an empty AuthChallengeRequest or ConfigRequest, or
   the auth proof SchedulerMessage that opens the scheduler stream */

#define FD_BAM_GRPC_REQUEST_MAX (512UL)

static inline fd_grpc_h2_stream_t *
fd_bam_grpc_request_start( fd_grpc_client_t *      client,
                           char const *            path,
                           ulong                   path_len,
                           ulong                   request_ctx,
                           fd_pb_msgdesc_t const * desc,
                           void const *            message,
                           int                     is_streaming ) {
  if( FD_UNLIKELY( fd_grpc_client_request_is_blocked( client ) ) ) return NULL;

  uchar buf[ FD_BAM_GRPC_REQUEST_MAX ];
  ulong buf_sz = fd_ulong_min( sizeof(buf), client->pb_tx_max - sizeof(fd_grpc_hdr_t) );
  if( FD_UNLIKELY( !fd_pb_encode( desc, message, buf, &buf_sz ) ) ) {
    FD_LOG_WARNING(( "Failed to encode Protobuf message (%.*s). This is a bug (insufficient buffer space?)", (int)path_len, path ));
    return NULL;
  }
  return fd_grpc_client_request_start( client, path, path_len, request_ctx, buf, buf_sz, NULL, 0UL, is_streaming );
}

/* Encodes in place, after the gRPC header in the client's TX buffer,
   which the checks guarantee is not being sent. */

static inline int
fd_bam_grpc_stream_send_msg( fd_grpc_client_t *      client,
                             fd_grpc_h2_stream_t *   stream,
                             fd_pb_msgdesc_t const * desc,
                             void const *            message ) {
  if( FD_UNLIKELY( !client || !stream ) ) return 0;
  if( FD_UNLIKELY( client->conn->flags & FD_H2_CONN_FLAGS_DEAD ) ) return 0;
  if( FD_UNLIKELY( !fd_h2_rbuf_is_empty( client->frame_tx ) ) ) return 0;
  if( FD_UNLIKELY( client->request_tx_op->chunk_sz > 0UL ) ) return 0;
  if( FD_UNLIKELY( client->request_stream != NULL && client->request_stream != stream ) ) return 0;
  if( FD_UNLIKELY( stream->s.state!=FD_H2_STREAM_STATE_OPEN &&
                   stream->s.state!=FD_H2_STREAM_STATE_CLOSING_RX ) ) return 0;

  FD_TEST( client->pb_tx_max > sizeof(fd_grpc_hdr_t) );
  uchar * proto_buf = client->pb_tx + sizeof(fd_grpc_hdr_t);
  ulong   proto_sz  = client->pb_tx_max - sizeof(fd_grpc_hdr_t);
  if( FD_UNLIKELY( !fd_pb_encode( desc, message, proto_buf, &proto_sz ) ) ) {
    FD_LOG_WARNING(( "Failed to encode Protobuf message for stream_id=%u. This is a bug (insufficient buffer space?)", stream->s.stream_id ));
    return 0;
  }
  return fd_grpc_client_stream_send_msg( client, stream, proto_buf, proto_sz );
}

#endif /* HEADER_fd_src_disco_bam_fd_bam_grpc_h */
