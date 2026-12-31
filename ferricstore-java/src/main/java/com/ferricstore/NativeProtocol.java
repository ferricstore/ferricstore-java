package com.ferricstore;

final class NativeProtocol {
    static final byte[] MAGIC = {'F', 'S', 'N', 'P'};
    static final int REQUEST_VERSION = 0x01;
    static final int RESPONSE_VERSION = 0x81;
    static final int HEADER_BYTES = 24;

    static final int FLAG_CUSTOM_PAYLOAD = 0x02;
    static final int FLAG_NO_REPLY = 0x10;
    static final int FLAG_MORE_CHUNKS = 0x20;

    static final int OP_HELLO = 0x0001;
    static final int OP_AUTH = 0x0002;
    static final int OP_QUIT = 0x0009;
    static final int OP_GOAWAY = 0x000A;
    static final int OP_PIPELINE = 0x000E;
    static final int OP_EVENT = 0x0010;
    static final int OP_COMMAND_EXEC = 0x0100;
    static final int OP_FLOW_GET = 0x0202;
    static final int OP_FLOW_CLAIM_DUE = 0x0203;
    static final int OP_FLOW_VALUE_MGET = 0x020C;
    static final int OP_FLOW_CREATE_MANY = 0x020F;
    static final int OP_FLOW_QUERY = 0x0231;
    static final int OP_FLOW_COMPLETE_AND_CLAIM = 0x025C;
    static final int OP_FLOW_PUSH_SUBSCRIBE = 0x025D;
    static final int OP_FLOW_PUSH_CREDIT = 0x025E;
    static final int OP_FLOW_PUSH_UNSUBSCRIBE = 0x025F;
    static final int OP_FLOW_PUSH_BATCH = 0x0260;
    static final int OP_FLOW_WORKER_HEARTBEAT = 0x0263;
    static final int OP_FLOW_WORKER_LEAVE = 0x0264;
    static final int OP_FLOW_WORKERS = 0x0265;
    static final int OP_FLOW_ARCHIVE_STATUS = 0x0266;
    static final int OP_FLOW_ARCHIVE_GET = 0x0267;
    static final int OP_FLOW_ARCHIVE_LIST = 0x0268;
    static final int OP_FLOW_ARCHIVE_RESTORE = 0x0269;
    static final int OP_FLOW_ARCHIVE_ERASE = 0x026A;

    static final int STATUS_OK = 0;
    static final int STATUS_ERROR = 1;
    static final int STATUS_AUTH = 2;
    static final int STATUS_NOPERM = 3;
    static final int STATUS_BUSY = 4;
    static final int STATUS_REROUTE = 5;
    static final int STATUS_BAD_REQUEST = 6;

    static final int DEFAULT_MAX_REQUEST_FRAME_BYTES = 16 * 1024 * 1024;
    static final int DEFAULT_MAX_RESPONSE_BYTES = 64 * 1024 * 1024;
    static final int DEFAULT_MAX_RESPONSE_CHUNKS = 1_024;
    static final int UNAUTHENTICATED_MAX_FRAME_BYTES = 64 * 1024;

    private NativeProtocol() {}
}
