package com.suhash.kafka.domain;
import org.springframework.data.jpa.repository.JpaRepository; import java.util.*;
public interface OrderRepository extends JpaRepository<Order,UUID>{ Optional<Order> findByIdempotencyKey(String k); }
