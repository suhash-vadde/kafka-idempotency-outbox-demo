package com.suhash.kafka.kafka;
import org.junit.jupiter.api.Test; import org.springframework.kafka.support.Acknowledgment; import static org.mockito.Mockito.*;
class OrderEventConsumerTest{
 String payload="{\"idempotencyKey\":\"k1\"}";
 @Test void duplicateEventSkipsSideEffectButAcks(){ var repo=mock(ProcessedEventRepository.class); var ack=mock(Acknowledgment.class);
  when(repo.existsById("k1")).thenReturn(true); new OrderEventConsumer(repo).onOrder(payload,ack);
  verify(repo,never()).save(any()); verify(ack).acknowledge(); }
 @Test void firstEventRecordsProcessedMarker(){ var repo=mock(ProcessedEventRepository.class); var ack=mock(Acknowledgment.class);
  when(repo.existsById("k1")).thenReturn(false); new OrderEventConsumer(repo).onOrder(payload,ack);
  verify(repo).save(any()); verify(ack).acknowledge(); }
}
