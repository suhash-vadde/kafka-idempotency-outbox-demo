package com.suhash.kafka.outbox;
import jakarta.persistence.*; import java.time.Instant; import java.util.UUID;
@Entity @Table(name="outbox_events",indexes=@Index(name="idx_outbox_unpublished",columnList="published_at,created_at"))
public class OutboxEvent {
 @Id private UUID id; @Column(nullable=false) private String aggregateId; @Column(nullable=false) private String eventType;
 @Column(nullable=false,columnDefinition="TEXT") private String payload; @Column(nullable=false) private Instant createdAt;
 private Instant publishedAt; private int attempts;
 protected OutboxEvent(){}
 public OutboxEvent(UUID id,String agg,String type,String payload){this.id=id;aggregateId=agg;eventType=type;this.payload=payload;createdAt=Instant.now();}
 public void markPublished(){publishedAt=Instant.now();} public void recordAttempt(){attempts++;}
 public UUID getId(){return id;} public String getAggregateId(){return aggregateId;} public String getPayload(){return payload;} public Instant getPublishedAt(){return publishedAt;}
}
