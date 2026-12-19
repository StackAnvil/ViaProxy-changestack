/*
 * This file is part of ViaProxy - https://github.com/RaphiMC/ViaProxy
 * Copyright (C) 2021-2026 RK_01/RaphiMC and contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package net.raphimc.viaproxy.proxy.client2proxy;

import com.google.common.net.HostAndPort;
import com.viaversion.viaversion.api.protocol.version.ProtocolVersion;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import net.raphimc.netminecraft.constants.ConnectionState;
import net.raphimc.netminecraft.constants.IntendedState;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.status.C2SStatusRequestPacket;
import net.raphimc.viabedrock.api.BedrockProtocolVersion;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.protocoltranslator.viaproxy.ViaProxyConfig;
import net.raphimc.viaproxy.proxy.session.DummyProxyConnection;
import net.raphimc.viaproxy.proxy.session.UserOptions;
import net.raphimc.viaproxy.proxy.util.ChannelUtil;
import net.raphimc.viaproxy.util.address.NetherNetLanAddress;
import net.raphimc.viaproxy.util.address.NetherNetXboxAddress;
import net.raphimc.viaproxy.util.address.NetherNetXboxJsonRpcAddress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledFuture;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

final class OfflineHttpIdentityLoginTest {

    @Test
    void onlyOfflineBedrockHttpLoginAndTransferRequireAnEarlyIdentity() {
        final SocketAddress http = new InetSocketAddress("127.0.0.1", 19132);
        final List<SocketAddress> nonHttp = List.of(new NetherNetLanAddress("127.0.0.1", 19132), new NetherNetXboxAddress("123"), new NetherNetXboxJsonRpcAddress("123"));
        for (final IntendedState state : List.of(IntendedState.LOGIN, IntendedState.TRANSFER)) {
            assertTrue(Client2ProxyHandler.requiresHttpIdentityLogin(http, BedrockProtocolVersion.BEDROCK_LATEST, state, false));
            assertFalse(Client2ProxyHandler.requiresHttpIdentityLogin(http, BedrockProtocolVersion.BEDROCK_LATEST, state, true));
            for (final SocketAddress address : nonHttp) {
                assertFalse(Client2ProxyHandler.requiresHttpIdentityLogin(address, BedrockProtocolVersion.BEDROCK_LATEST, state, false));
            }
            assertFalse(Client2ProxyHandler.requiresHttpIdentityLogin(http, ProtocolVersion.v26_4, state, false));
        }
        assertFalse(Client2ProxyHandler.requiresHttpIdentityLogin(http, BedrockProtocolVersion.BEDROCK_LATEST, IntendedState.STATUS, false));
    }

    @Nested
    class DeferredLogin {

        private final Handler handler = new Handler();
        private final List<C2SLoginHelloPacket> received = new ArrayList<>();
        private Field config;
        private ViaProxyConfig oldConfig;
        private EmbeddedChannel channel;
        private Field pending;
        private Field timeout;
        private ScheduledFuture<?> deadline;

        @BeforeEach
        void defer() throws Exception {
            this.config = ViaProxy.class.getDeclaredField("CONFIG");
            this.config.setAccessible(true);
            this.oldConfig = ViaProxy.getConfig();
            this.config.set(null, new ViaProxyConfig());
            this.channel = new EmbeddedChannel(this.handler);
            ChannelUtil.disableAutoRead(this.channel);
            final var method = Client2ProxyHandler.class.getDeclaredMethod("connect", SocketAddress.class, ProtocolVersion.class, ProtocolVersion.class,
                    IntendedState.class, HostAndPort.class, UserOptions.class, String[].class);
            method.setAccessible(true);
            method.invoke(this.handler, new InetSocketAddress("127.0.0.1", 19132), BedrockProtocolVersion.BEDROCK_LATEST,
                    ProtocolVersion.v26_4, IntendedState.LOGIN, HostAndPort.fromParts("127.0.0.1", 25565), new UserOptions(null), new String[]{"127.0.0.1"});
            this.pending = field("pendingIdentityLogin");
            this.timeout = field("identityLoginTimeout");
            this.deadline = (ScheduledFuture<?>) this.timeout.get(this.handler);
            assertNotNull(this.pending.get(this.handler));
            this.pending.set(this.handler, (Consumer<C2SLoginHelloPacket>) hello -> {
                assertTrue(this.deadline.isCancelled());
                this.received.add(hello);
            });
        }

        @AfterEach
        void release() throws Exception {
            try {
                if (this.channel != null) {
                    this.channel.finishAndReleaseAll();
                }
            } finally {
                this.config.set(null, this.oldConfig);
            }
        }

        @Test
        void consumesOneHelloAndCancelsItsDeadlineBeforeTheBackendCallback() throws Exception {
            assertTrue(this.channel.config().isAutoRead());
            final C2SLoginHelloPacket hello = new C2SLoginHelloPacket();
            this.channel.writeInbound(hello);
            assertEquals(1, this.received.size());
            assertSame(hello, this.received.get(0));
            assertNull(this.pending.get(this.handler));
            assertNull(this.timeout.get(this.handler));
            assertFalse(this.channel.config().isAutoRead());
            assertNull(this.handler.failure);
        }

        @Test
        void disconnectDropsTheDeferredCallbackAndDeadline() throws Exception {
            this.channel.close();
            assertNull(this.pending.get(this.handler));
            assertNull(this.timeout.get(this.handler));
            assertTrue(this.deadline.isCancelled());
            assertTrue(this.received.isEmpty());
        }

        @Test
        void anUnexpectedPacketCannotRemainQueuedOrOpenABackend() throws Exception {
            this.channel.writeInbound(new C2SStatusRequestPacket());
            assertInstanceOf(IllegalStateException.class, this.handler.failure);
            assertNull(this.pending.get(this.handler));
            assertTrue(this.deadline.isCancelled());
            assertTrue(this.received.isEmpty());
        }
    }

    private static Field field(final String name) throws Exception {
        final Field field = Client2ProxyHandler.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static final class Handler extends Client2ProxyHandler {
        private Throwable failure;

        @Override
        public void channelActive(final ChannelHandlerContext context) throws Exception {
            final DummyProxyConnection connection = new DummyProxyConnection(context.channel());
            connection.setClientVersion(ProtocolVersion.v26_4);
            connection.setC2pConnectionState(ConnectionState.LOGIN);
            field("proxyConnection").set(this, connection);
        }

        @Override
        public void exceptionCaught(final ChannelHandlerContext context, final Throwable cause) {
            this.failure = cause;
            context.close();
        }
    }
}
