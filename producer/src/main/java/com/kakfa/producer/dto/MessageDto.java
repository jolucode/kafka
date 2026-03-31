package com.kakfa.producer.dto;

public class MessageDto {
    
    private String content;
    private String topic;
    private String key;
    private String partitionStrategy;

    public MessageDto() {
    }

    public MessageDto(String content, String topic, String key, String partitionStrategy) {
        this.content = content;
        this.topic = topic;
        this.key = key;
        this.partitionStrategy = partitionStrategy;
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

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public String getPartitionStrategy() {
        return partitionStrategy;
    }

    public void setPartitionStrategy(String partitionStrategy) {
        this.partitionStrategy = partitionStrategy;
    }
}
