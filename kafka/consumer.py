# Write your kafka consumer debugger code here 
from kafka import KafkaConsumer
import json

def consume_and_aggregate(topic_name, group_id='group-a'): # Task 5 (we set a group_id to see the offset when we change consumer groups).
   
    consumer = KafkaConsumer(
        topic_name,
        bootstrap_servers=['localhost:9092'],
        group_id=group_id,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest' 
    )
    
    print(f"Listening to topic: {topic_name}")
    print("=" * 60)
    
    message_count = 0
    total_amount = 0.0
    
    try:
        for message in consumer:
            print(f"\nMessage {message_count + 1}")
            print(f"  Partition: {message.partition}")
            print(f"  Offset: {message.offset}")
            print(f"  Raw data: {message.value}")
            
            row_data = message.value
            amount = float(row_data.get('amount', 0))
            total_amount += amount
            
            message_count += 1
            
            print(f"  Amount: {amount}")
            print(f"  Running Total: {total_amount}")
            print("-" * 60)
    
    except KeyboardInterrupt:
        print("\nConsumer stopped by user")
    except Exception as e:
        print(f"\nError: {e}")
    finally:
        consumer.close()
        print("\n" + "=" * 60)
        print(f"FINAL STATISTICS")
        print(f"  Total messages: {message_count}")
        print(f"  Total amount: {total_amount}")
        print("=" * 60)

if __name__ == "__main__":
    TOPIC = "transactions"
    GROUP_ID = "group-a"
    consume_and_aggregate(TOPIC, GROUP_ID)