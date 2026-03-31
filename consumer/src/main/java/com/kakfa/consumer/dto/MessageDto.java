package com.kakfa.consumer.dto;

import java.time.LocalDateTime;

public class MessageDto {
    
    private String content;
    private String topic;
    private int partition;
    private long offset;
    private LocalDateTime receivedAt;

    public MessageDto() {
    }

    public MessageDto(String content, String topic, int partition, long offset) {
        this.content = content;
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.receivedAt = LocalDateTime.now();
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public int getPartition() {
        return partition;
    }

    public void setPartition(int partition) {
        this.partition = partition;
    }

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    public LocalDateTime getReceivedAt() {
        return receivedAt;
    }

    public void setReceivedAt(LocalDateTime receivedAt) {
        this.receivedAt = receivedAt;
    }
}
