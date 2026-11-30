package com.xfwang1993.seckill.integrations;

import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.listener.NamingEvent;
import com.alibaba.nacos.api.naming.pojo.Instance;
import io.grpc.EquivalentAddressGroup;
import io.grpc.NameResolver;
import io.grpc.Status;

import java.net.InetSocketAddress;
import java.net.URI;
import java.util.List;

/** Resolves nacos:///service-name against the naming client's watched set and local snapshot. */
public final class NacosEndpointResolver extends NameResolver.Factory {
    private final NamingService naming;
    private final String group;

    public NacosEndpointResolver(NamingService naming, String group) {
        this.naming = naming;
        this.group = group;
    }

    @Override
    public String getDefaultScheme() {
        return "nacos";
    }

    @Override
    public NameResolver newNameResolver(URI target, NameResolver.Args args) {
        if (!getDefaultScheme().equals(target.getScheme()) || target.getPath().length() < 2) {
            return null;
        }
        String service = target.getPath().substring(1);
        return new NameResolver() {
            private Listener2 listener;
            private final EventListener watch = event -> {
                if (event instanceof NamingEvent change) {
                    publish(change.getInstances());
                }
            };
            private boolean subscribed;
            private boolean closed;

            @Override
            public String getServiceAuthority() {
                return service;
            }

            @Override
            public void start(Listener2 listener) {
                this.listener = listener;
                refresh();
            }

            @Override
            public void refresh() {
                args.getOffloadExecutor().execute(() -> {
                    synchronized (this) {
                        if (closed) {
                            return;
                        }
                        try {
                            if (!subscribed) {
                                naming.subscribe(service, group, watch);
                                subscribed = true;
                            }
                            publish(naming.selectInstances(service, group, true));
                        } catch (NacosException ex) {
                            listener.onError(Status.UNAVAILABLE.withDescription("Service discovery unavailable").withCause(ex));
                        }
                    }
                });
            }

            private synchronized void publish(List<Instance> instances) {
                if (closed) {
                    return;
                }
                List<EquivalentAddressGroup> addresses = instances.stream()
                        .filter(instance -> instance.isHealthy() && instance.isEnabled())
                        .map(instance -> new EquivalentAddressGroup(new InetSocketAddress(instance.getIp(), instance.getPort())))
                        .toList();
                if (addresses.isEmpty()) {
                    listener.onError(Status.UNAVAILABLE.withDescription("No healthy instances for " + service));
                } else {
                    listener.onResult2(ResolutionResult.newBuilder().setAddresses(addresses).build());
                }
            }

            @Override
            public synchronized void shutdown() {
                closed = true;
                if (subscribed) {
                    try {
                        naming.unsubscribe(service, group, watch);
                    } catch (NacosException ignored) {
                        // Spring also disposes the shared naming client on application shutdown.
                    }
                }
            }
        };
    }
}
