package com.suhash.kafka.outbox;
import org.springframework.data.jpa.repository.*; import org.springframework.data.domain.Pageable; import java.util.*;
public interface OutboxRepository extends JpaRepository<OutboxEvent,UUID>{
 @Query("select e from OutboxEvent e where e.publishedAt is null order by e.createdAt") List<OutboxEvent> findUnpublished(Pageable p);
}
