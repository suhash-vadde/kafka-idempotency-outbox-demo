package com.suhash.kafka.outbox;
import org.springframework.beans.factory.annotation.Value; import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate; import org.springframework.scheduling.annotation.Scheduled; import org.springframework.stereotype.Component; import org.springframework.transaction.annotation.Transactional;
/** Polling relay. Publish-then-mark means a crash can republish: consumers must be idempotent. */
@Component public class OutboxRelay {
 private final OutboxRepository repo; private final KafkaTemplate<String,String> kafka; private final String topic;
 public OutboxRelay(OutboxRepository r,KafkaTemplate<String,String> k,@Value("${app.topics.orders}")String t){repo=r;kafka=k;topic=t;}
 @Scheduled(fixedDelayString="${app.outbox.poll-ms:1000}") @Transactional
 public void publishPending(){
  for(OutboxEvent e: repo.findUnpublished(PageRequest.of(0,50))){
   e.recordAttempt();
   kafka.send(topic,e.getAggregateId(),e.getPayload()).join(); // key=orderId keeps per-order ordering
   e.markPublished();
  }
 }
}
