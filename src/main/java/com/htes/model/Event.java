package com.htes.model;

import lombok.Data;

@Data
public class Event {
    private String eventId;
    private String userId;
    private int amount;
}
