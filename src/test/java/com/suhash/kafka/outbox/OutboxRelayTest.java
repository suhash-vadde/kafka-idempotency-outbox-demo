package com.suhash.kafka.outbox;
import org.junit.jupiter.api.Test; import org.springframework.kafka.core.KafkaTemplate; import static org.mockito.Mockito.*;
import java.util.*; import java.util.concurrent.CompletableFuture;
class OutboxRelayTest{
 @Test void publishesUnpublishedAndMarksPublished(){ var repo=mock(OutboxRepository.class); KafkaTemplate<String,String> kafka=mock(KafkaTemplate.class);
  var e=new OutboxEvent(UUID.randomUUID(),"order-1","OrderCreated","{}");
  when(repo.findUnpublished(any())).thenReturn(List.of(e));
  when(kafka.send(anyString(),anyString(),anyString())).thenReturn(CompletableFuture.completedFuture(null));
  new OutboxRelay(repo,kafka,"orders.created.v1").publishPending();
  verify(kafka).send("orders.created.v1","order-1","{}"); org.junit.jupiter.api.Assertions.assertNotNull(e.getPublishedAt()); }
}
