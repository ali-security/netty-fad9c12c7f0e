/*
 * Copyright 2024 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.compression;

import com.github.luben.zstd.ZstdInputStreamNoFinalizer;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.util.internal.ObjectUtil;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;

/**
 * Decompresses a compressed block {@link ByteBuf} using the Zstandard algorithm.
 * See <a href="https://facebook.github.io/zstd">Zstandard</a>.
 */
public final class ZstdDecoder extends ByteToMessageDecoder {
    // Don't use static here as we want to still allow to load the classes.
    {
        try {
            Zstd.ensureAvailability();
        } catch (Throwable throwable) {
            throw new ExceptionInInitializerError(throwable);
        }
    }

    private static final int DEFAULT_MAX_FORWARD_BYTES = CompressionUtil.DEFAULT_MAX_FORWARD_BYTES;
    // Output buffer size while maxForwardBytes is zero or negative: such a threshold forwards every buffer that has
    // content, but cannot size one.
    static final int DEFAULT_OUTPUT_BUFFER_SIZE = 64 * 1024;

    private final int maxForwardBytes;
    private final int outputBufferSize;
    private final MutableByteBufInputStream inputStream = new MutableByteBufInputStream();
    private ZstdInputStreamNoFinalizer zstdIs;

    private boolean needsRead;
    private State currentState = State.DECOMPRESS_DATA;

    /**
     * Current state of stream.
     */
    private enum State {
        DECOMPRESS_DATA,
        CORRUPTED
    }

    /**
     * Creates a new instance that forwards decompressed data in buffers of at most 4 MiB.
     */
    public ZstdDecoder() {
        this(4 * 1024 * 1024);
    }

    /**
     * Creates a new instance.
     *
     * @param maximumAllocationSize the maximum size of a single decompressed buffer that is forwarded through the
     *                              pipeline. Must be &gt;= 0. If zero, a default threshold is used.
     */
    public ZstdDecoder(int maximumAllocationSize) {
        this(maximumAllocationSize, DEFAULT_MAX_FORWARD_BYTES);
    }

    // Package-private for testing, as the default is read from a system property once per JVM.
    ZstdDecoder(int maximumAllocationSize, int defaultMaxForwardBytes) {
        ObjectUtil.checkPositiveOrZero(maximumAllocationSize, "maximumAllocationSize");
        this.maxForwardBytes = maximumAllocationSize > 0 ? maximumAllocationSize : defaultMaxForwardBytes;
        this.outputBufferSize = maxForwardBytes > 0 ? maxForwardBytes : DEFAULT_OUTPUT_BUFFER_SIZE;
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        needsRead = true;
        try {
            if (currentState == State.CORRUPTED) {
                in.skipBytes(in.readableBytes());
                return;
            }
            inputStream.current = in;

            ByteBuf outBuffer = null;

            final int compressedLength = in.readableBytes();
            try {
                long uncompressedLength = frameContentSize(in, compressedLength);
                if (uncompressedLength <= 0) {
                    // Let's start with the compressedLength * 2 as often we will not have everything
                    // we need in the in buffer and don't want to reserve too much memory.
                    uncompressedLength = compressedLength * 2L;
                }

                int w;
                do {
                    if (outBuffer == null) {
                        // The frame content size is read from the (untrusted) frame header, so never use it
                        // to size the buffer beyond what we forward in one go.
                        outBuffer = ctx.alloc().heapBuffer((int) Math.min(outputBufferSize, uncompressedLength));
                    }
                    do {
                        w = outBuffer.writeBytes(zstdIs, outBuffer.writableBytes());
                    } while (w > 0 && outBuffer.isWritable());
                    if (outBuffer.isReadable() &&
                            (!outBuffer.isWritable() || outBuffer.readableBytes() >= maxForwardBytes)) {
                        needsRead = false;
                        ctx.fireChannelRead(outBuffer);
                        outBuffer = null;
                    }
                } while (w > 0);
                if (outBuffer != null && outBuffer.isReadable()) {
                    needsRead = false;
                    ctx.fireChannelRead(outBuffer);
                    outBuffer = null;
                }
            } finally {
                if (outBuffer != null) {
                    outBuffer.release();
                }
            }
        } catch (Exception e) {
            currentState = State.CORRUPTED;
            throw new DecompressionException(e);
        } finally {
            inputStream.current = null;
        }
    }

    /**
     * Returns the Frame_Content_Size declared by the frame header at the reader index of {@code in}, or a value
     * {@code <= 0} if it is unknown or can't be read without copying.
     */
    private static long frameContentSize(ByteBuf in, int length) {
        if (in.hasArray()) {
            return com.github.luben.zstd.Zstd.getFrameContentSize(
                    in.array(), in.arrayOffset() + in.readerIndex(), length);
        }
        if (in.isDirect() && in.nioBufferCount() == 1) {
            return com.github.luben.zstd.Zstd.getFrameContentSize(
                    CompressionUtil.safeNioBuffer(in, in.readerIndex(), length));
        }
        return 0;
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) throws Exception {
        // Discard bytes of the cumulation buffer if needed.
        discardSomeReadBytes();

        if (needsRead && !ctx.channel().config().isAutoRead()) {
            ctx.read();
        }
        ctx.fireChannelReadComplete();
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
        super.handlerAdded(ctx);
        zstdIs = new ZstdInputStreamNoFinalizer(inputStream);
        zstdIs.setContinuous(true);
    }

    @Override
    protected void handlerRemoved0(ChannelHandlerContext ctx) throws Exception {
        try {
            closeSilently(zstdIs);
        } finally {
            super.handlerRemoved0(ctx);
        }
    }

    private static void closeSilently(Closeable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (IOException ignore) {
                // ignore
            }
        }
    }

    private static final class MutableByteBufInputStream extends InputStream {
        ByteBuf current;

        @Override
        public int read() {
            if (current == null || !current.isReadable()) {
                return -1;
            }
            return current.readByte() & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            int available = available();
            if (available == 0) {
                return -1;
            }

            len = Math.min(available, len);
            current.readBytes(b, off, len);
            return len;
        }

        @Override
        public int available() {
            return current == null ? 0 : current.readableBytes();
        }
    }
}
