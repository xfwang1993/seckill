package com.xfwang1993.seckill.integrations;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.xfwang1993.seckill.api.common.IngressOverloadFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ByteArrayResource;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.Executor;

@Configuration(proxyBeanMethods = false)
@Profile("integrations")
@ConditionalOnProperty(name = "seckill.nacos.enabled", matchIfMissing = true)
@EnableConfigurationProperties(NacosConfiguration.Settings.class)
class NacosConfiguration {
    private static final Logger log = LoggerFactory.getLogger(NacosConfiguration.class);

    @ConfigurationProperties("seckill.nacos")
    record Settings(String serverAddr, String namespace, String dataId, String group, String username, String password) {
        Properties properties() {
            Properties properties = new Properties();
            properties.setProperty(PropertyKeyConst.SERVER_ADDR, serverAddr);
            properties.setProperty(PropertyKeyConst.NAMESPACE, namespace);
            properties.setProperty("namingLoadCacheAtStart", "true");
            if (username != null && password != null) {
                properties.setProperty(PropertyKeyConst.USERNAME, username);
                properties.setProperty(PropertyKeyConst.PASSWORD, password);
            }
            return properties;
        }
    }

    @Bean(destroyMethod = "shutDown")
    @Lazy
    NamingService namingService(Settings settings) throws NacosException {
        return NacosFactory.createNamingService(settings.properties());
    }

    @Bean
    @Lazy
    NacosEndpointResolver endpointResolver(NamingService naming, Settings settings) {
        return new NacosEndpointResolver(naming, settings.group());
    }

    @Bean(destroyMethod = "shutDown")
    ConfigService nacosConfigService(Settings settings) throws NacosException {
        return NacosFactory.createConfigService(settings.properties());
    }

    @Bean
    ApplicationRunner watchIngressLimits(Settings settings, ConfigService client, IngressOverloadFilter filter) {
        Listener listener = new Listener() {
            public Executor getExecutor() {
                return null; // Use Nacos' managed listener executor.
            }

            public void receiveConfigInfo(String text) {
                if (text == null || text.isBlank()) {
                    return;
                }
                try {
                    YamlPropertiesFactoryBean parser = new YamlPropertiesFactoryBean();
                    parser.setResources(new ByteArrayResource(text.getBytes(StandardCharsets.UTF_8)));
                    Properties properties = parser.getObject();
                    int qps = Integer.parseInt(properties.getProperty("seckill.overload.max-qps-per-node"));
                    int burst = Integer.parseInt(properties.getProperty("seckill.overload.burst-capacity"));
                    if (qps < 1 || burst < 1) {
                        throw new IllegalArgumentException("Limits must be positive");
                    }
                    filter.updateLimits(qps, burst);
                } catch (RuntimeException ex) {
                    log.warn("event=invalid_nacos_ingress_config");
                }
            }
        };
        return args -> {
            // Register the watch before loading the snapshot so a temporary outage still permits recovery.
            client.addListener(settings.dataId(), settings.group(), listener);
            try {
                listener.receiveConfigInfo(client.getConfig(settings.dataId(), settings.group(), 1000));
            } catch (NacosException ex) {
                log.warn("event=nacos_snapshot_unavailable errorCode={}", ex.getErrCode());
            }
        };
    }
}
