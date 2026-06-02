CXX      = g++
CXXFLAGS = -std=c++17 -Wall -Wextra -O2 -g
TARGET   = mini_redis
SRC      = mini_redis.cpp

.PHONY: all clean run test stress

all: $(TARGET)

$(TARGET): $(SRC)
	$(CXX) $(CXXFLAGS) -o $(TARGET) $(SRC)

clean:
	rm -f $(TARGET) redis.aof redis.aof.tmp

run: $(TARGET)
	./$(TARGET)

test: $(TARGET)
	@echo "=== Starting Mini Redis on port 16379 ==="
	@./$(TARGET) 16379 & PID=$$!; sleep 1
	@echo ""
	@echo "--- Test 1: PING ---"
	@echo "PING" | nc -q1 localhost 16379 2>/dev/null || echo "PING" | nc -w1 localhost 16379
	@echo ""
	@echo "--- Test 2: SET/GET ---"
	@printf "SET name zhangsan\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "SET name zhangsan\r\n" | nc -w1 localhost 16379
	@printf "GET name\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "GET name\r\n" | nc -w1 localhost 16379
	@echo ""
	@echo "--- Test 3: DEL ---"
	@printf "DEL name\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "DEL name\r\n" | nc -w1 localhost 16379
	@printf "GET name\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "GET name\r\n" | nc -w1 localhost 16379
	@echo ""
	@echo "--- Test 4: EXPIRE/TTL ---"
	@printf "SET tmp_key hello\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "SET tmp_key hello\r\n" | nc -w1 localhost 16379
	@printf "EXPIRE tmp_key 5\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "EXPIRE tmp_key 5\r\n" | nc -w1 localhost 16379
	@printf "TTL tmp_key\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "TTL tmp_key\r\n" | nc -w1 localhost 16379
	@echo ""
	@echo "--- Test 5: LPUSH/RPOP/LLEN/LRANGE ---"
	@printf "LPUSH fruits apple banana cherry\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "LPUSH fruits apple banana cherry\r\n" | nc -w1 localhost 16379
	@printf "LLEN fruits\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "LLEN fruits\r\n" | nc -w1 localhost 16379
	@printf "LRANGE fruits 0 -1\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "LRANGE fruits 0 -1\r\n" | nc -w1 localhost 16379
	@printf "RPOP fruits\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "RPOP fruits\r\n" | nc -w1 localhost 16379
	@echo ""
	@echo "--- Test 6: INFO ---"
	@printf "INFO\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "INFO\r\n" | nc -w1 localhost 16379
	@echo ""
	@echo "--- Test 7: DBSIZE ---"
	@printf "DBSIZE\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "DBSIZE\r\n" | nc -w1 localhost 16379
	@echo ""
	@echo "--- Test 8: FLUSHALL ---"
	@printf "FLUSHALL\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "FLUSHALL\r\n" | nc -w1 localhost 16379
	@printf "DBSIZE\r\n" | nc -q1 localhost 16379 2>/dev/null || printf "DBSIZE\r\n" | nc -w1 localhost 16379
	@echo ""
	@echo "=== Stopping server (PID=$$PID) ==="
	@kill $$PID 2>/dev/null; wait $$PID 2>/dev/null; true
	@echo "=== All tests done! ==="

stress: $(TARGET)
	@echo "=== Stress Test ==="
	@./$(TARGET) 16380 & PID=$$!; sleep 1
	@echo "Sending 1000 SET requests..."
	@for i in $$(seq 1 1000); do printf "SET key$$i value$$i\r\n" | nc -q1 localhost 16380 2>/dev/null || printf "SET key$$i value$$i\r\n" | nc -w1 localhost 16380; done
	@echo "Sending 1000 GET requests..."
	@for i in $$(seq 1 1000); do printf "GET key$$i\r\n" | nc -q1 localhost 16380 2>/dev/null || printf "GET key$$i\r\n" | nc -w1 localhost 16380; done
	@echo "Sending 1000 PING requests..."
	@for i in $$(seq 1 1000); do printf "PING\r\n" | nc -q1 localhost 16380 2>/dev/null || printf "PING\r\n" | nc -w1 localhost 16380; done
	@kill $$PID 2>/dev/null; wait $$PID 2>/dev/null; true
	@echo "=== Stress test done! ==="
