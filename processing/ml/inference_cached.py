
import sys
import redis

def main():
    if len(sys.argv) != 4:
        print("Usage: python3 inference.py <day_of_week> <hour_of_day> <category>")
        sys.exit(1)

    day_of_week = int(sys.argv[1])
    hour_of_day = int(sys.argv[2])
    category = sys.argv[3]

    # Connect to Redis
    r = redis.Redis(host='localhost', port=6379, db=0)

    # Build key
    key = f"{day_of_week}_{hour_of_day}_{category}"

    prediction = r.get(key)

    if prediction is not None:
        print(f"Predicted total_count from cache: {prediction.decode('utf-8')}")
    else:
        print("Prediction not found in cache.")

if __name__ == "__main__":
    main()
