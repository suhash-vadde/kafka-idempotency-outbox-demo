package com.suhash.kafka.domain;
import jakarta.persistence.*; import java.math.BigDecimal; import java.time.Instant; import java.util.UUID;
@Entity @Table(name="orders")
public class Order {
 @Id private UUID id; @Column(nullable=false,unique=true) private String idempotencyKey;
 @Column(nullable=false) private String customerId; @Column(nullable=false) private BigDecimal amount;
 @Column(nullable=false) private String status; @Column(nullable=false) private Instant createdAt;
 protected Order(){}
 public Order(UUID id,String k,String c,BigDecimal a){this.id=id;idempotencyKey=k;customerId=c;amount=a;status="CREATED";createdAt=Instant.now();}
 public UUID getId(){return id;} public String getIdempotencyKey(){return idempotencyKey;} public String getStatus(){return status;}
}
