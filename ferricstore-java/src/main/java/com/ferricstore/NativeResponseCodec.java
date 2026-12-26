package com.ferricstore;

final class NativeResponseCodec {
    record Response(int status, Object value) {}

    private NativeResponseCodec() {}

    static Response decode(byte[] body) {
        if (body.length < 3) {
            throw new NativeProtocolException(
                    "native response body must contain a status and one typed value");
        }
        int status = (Byte.toUnsignedInt(body[0]) << 8) | Byte.toUnsignedInt(body[1]);
        Object value =
                status == NativeProtocol.STATUS_OK
                        ? NativeValueCodec.decode(body, 2)
                        : NativeValueCodec.decodeAllowingDuplicateMapKeys(body, 2);
        return new Response(status, value);
    }

    /** The value of a successful response; a refusal is thrown as the type of what it refused. */
    static Object requireOk(Response response) {
        NativeServerException refusal = refusal(response);
        if (refusal != null) {
            throw FerricStoreErrors.map(refusal);
        }
        return response.value();
    }

    /** The server's refusal as it answered it; {@code null} for a successful response. */
    static NativeServerException refusal(Response response) {
        return response.status() == NativeProtocol.STATUS_OK
                ? null
                : new NativeServerException(response.status(), response.value());
    }
}
