package com.doom.producer;

import com.launchdarkly.eventsource.EventSource;
import com.launchdarkly.eventsource.background.BackgroundEventSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.util.concurrent.TimeUnit;

@Service
public class WikimediaChangesProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private static final Logger LOGGER = LoggerFactory.getLogger(WikimediaChangesProducer.class);

    public WikimediaChangesProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage() throws InterruptedException {
        String topic = "wikimedia_recentchange";
        WikimediaChangesHandler handler = new WikimediaChangesHandler(topic, kafkaTemplate);

        String url = "https://stream.wikimedia.org/v2/stream/recentchange";

        // Build EventSource.Builder first (required by BackgroundEventSource.Builder)
        EventSource.Builder eventSourceBuilder = new EventSource.Builder(URI.create(url));

        // Pass handler and eventSourceBuilder into BackgroundEventSource.Builder
        BackgroundEventSource.Builder bgBuilder = new BackgroundEventSource.Builder(handler, eventSourceBuilder);

        BackgroundEventSource bgSource = bgBuilder.build();
        bgSource.start();
        LOGGER.info("BackgroundEventSource started for {}", url);

        try {
            // keep running (example: 10 minutes)
            TimeUnit.MINUTES.sleep(10);
        } finally {
            // graceful shutdown
            bgSource.close();
            LOGGER.info("BackgroundEventSource stopped");
        }
    }
}
