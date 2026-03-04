package com.example.hazelcastcrud.config;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.HazelcastInstance;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class HazelcastClientConfig {

    @Value("${hazelcast.client.address:localhost:5701}")
    private String hazelcastAddress;

    @Value("${hazelcast.cluster.name:dev}")
    private String clusterName;

    @Bean
    public HazelcastInstance hazelcastInstance() {
        ClientConfig clientConfig = new ClientConfig();

        // Set the cluster name to match the Docker Hazelcast container
        clientConfig.setClusterName(clusterName);

        // Point the client at the Docker-exposed port
        clientConfig.getNetworkConfig()
                .addAddress(hazelcastAddress);

        // Retry connection if Hazelcast isn't ready yet
        clientConfig.getConnectionStrategyConfig()
                .getConnectionRetryConfig()
                .setClusterConnectTimeoutMillis(10_000);

        return HazelcastClient.newHazelcastClient(clientConfig);
    }
}
