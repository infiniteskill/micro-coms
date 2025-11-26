package com.doom.producer;
import com.launchdarkly.eventsource.MessageEvent;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.background.BackgroundEventSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.net.URI;
import java.util.concurrent.TimeUnit;

public class WikimediaChangesHandler implements BackgroundEventHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(WikimediaChangesHandler.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topic;

    public WikimediaChangesHandler(String topic, KafkaTemplate<String, String> kafkaTemplate) {
        this.topic = topic;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public void onOpen() {
        LOGGER.info("SSE connection opened");
    }

    @Override
    public void onClosed() {
        LOGGER.info("SSE connection closed");
    }

    @Override
    public void onMessage(String event, MessageEvent messageEvent) {
        String data = messageEvent.getData();
        LOGGER.info("event data -> {}", data);
        // KafkaTemplate is thread-safe; safe to call from background thread
        kafkaTemplate.send(topic, data);
    }

    @Override
    public void onComment(String comment) {
        // ignore or log
    }

    @Override
    public void onError(Throwable t) {
        LOGGER.error("SSE error", t);
    }

    // Optionally override other BackgroundEventHandler methods if needed
}
