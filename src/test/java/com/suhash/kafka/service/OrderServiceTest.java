package com.suhash.kafka.service;
import com.suhash.kafka.domain.*; import com.suhash.kafka.outbox.*; import org.junit.jupiter.api.Test; import static org.mockito.Mockito.*; import static org.junit.jupiter.api.Assertions.*;
import java.math.BigDecimal; import java.util.Optional;
class OrderServiceTest{
 @Test void duplicateKeyReturnsExistingOrderWithoutSecondOutboxEvent(){
  var orders=mock(OrderRepository.class); var outbox=mock(OutboxRepository.class);
  Order existing=new Order(java.util.UUID.randomUUID(),"k1","c1",BigDecimal.TEN);
  when(orders.findByIdempotencyKey("k1")).thenReturn(Optional.of(existing));
  assertSame(existing,new OrderService(orders,outbox).create("k1","c1",BigDecimal.TEN));
  verify(outbox,never()).save(any()); }
 @Test void newOrderWritesOutboxInSameServiceCall(){
  var orders=mock(OrderRepository.class); var outbox=mock(OutboxRepository.class);
  when(orders.findByIdempotencyKey("k2")).thenReturn(Optional.empty());
  when(orders.save(any())).thenAnswer(i->i.getArgument(0));
  new OrderService(orders,outbox).create("k2","c1",BigDecimal.TEN);
  verify(outbox).save(any(OutboxEvent.class)); }
}
