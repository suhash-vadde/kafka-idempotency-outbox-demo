package com.suhash.kafka.api;
import com.suhash.kafka.domain.Order; import com.suhash.kafka.service.OrderService;
import jakarta.validation.constraints.*;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.*; import org.springframework.web.bind.annotation.*;
import java.math.BigDecimal; import java.util.Map;
@RestController @RequestMapping("/api/orders") public class OrderController {
 private final OrderService service; public OrderController(OrderService s){service=s;}
 public record CreateOrder(@NotBlank String customerId,@NotNull @Positive BigDecimal amount){}
 @PostMapping public ResponseEntity<Map<String,String>> create(@RequestHeader("Idempotency-Key")String key,@RequestBody @jakarta.validation.Valid CreateOrder req){
  Order o;
  try{
   o=service.create(key,req.customerId(),req.amount());
  }catch(DataIntegrityViolationException concurrentDuplicate){
   // Two requests with the same key raced: check-then-insert alone cannot stop both,
   // so the unique constraint on idempotency_key decides, and the loser returns the winner's order.
   o=service.findByIdempotencyKey(key).orElseThrow(()->concurrentDuplicate);
  }
  return ResponseEntity.status(HttpStatus.CREATED).body(Map.of("orderId",o.getId().toString(),"status",o.getStatus(),"idempotencyKey",key)); }
}
