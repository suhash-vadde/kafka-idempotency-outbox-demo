package com.suhash.kafka.kafka;
import jakarta.persistence.*; import java.time.Instant;
@Entity @Table(name="processed_events")
public class ProcessedEvent { @Id private String idempotencyKey; @Column(nullable=false) private Instant processedAt;
 protected ProcessedEvent(){} public ProcessedEvent(String k){idempotencyKey=k;processedAt=Instant.now();} }
