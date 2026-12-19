package com.suhash.kafka.service;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.suhash.kafka.domain.*; import com.suhash.kafka.outbox.*;
import org.springframework.stereotype.Service; import org.springframework.transaction.annotation.Transactional;
import java.math.BigDecimal; import java.util.Map; import java.util.Optional; import java.util.UUID;
/** Writes business row + outbox row in ONE local transaction: no dual-write to Kafka. */
@Service public class OrderService {
 private final OrderRepository orders; private final OutboxRepository outbox;
 private final ObjectMapper json=new ObjectMapper();
 public OrderService(OrderRepository o,OutboxRepository x){orders=o;outbox=x;}
 @Transactional public Order create(String key,String customer,BigDecimal amount){
  return orders.findByIdempotencyKey(key).orElseGet(()->{
   Order order=orders.save(new Order(UUID.randomUUID(),key,customer,amount));
   String payload=toJson(Map.of("orderId",order.getId().toString(),"customerId",customer,
                                  "amount",amount,"idempotencyKey",key));
   outbox.save(new OutboxEvent(UUID.randomUUID(),order.getId().toString(),"OrderCreated",payload));
   return order;});
 }
 /** Read in its own transaction, e.g. after a concurrent duplicate lost the unique-constraint race. */
 @Transactional(readOnly=true) public Optional<Order> findByIdempotencyKey(String key){
  return orders.findByIdempotencyKey(key);
 }
 private String toJson(Map<String,Object> event){
  try{ return json.writeValueAsString(event); }
  catch(JsonProcessingException e){ throw new IllegalStateException("could not serialise OrderCreated event",e); }
 }
}
