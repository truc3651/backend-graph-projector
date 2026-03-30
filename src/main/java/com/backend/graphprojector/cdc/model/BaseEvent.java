package com.backend.graphprojector.cdc.model;

import lombok.Data;

@Data
public class BaseEvent<T> {
    private String timestamp;
    private String environment;
    private T payload;
}
