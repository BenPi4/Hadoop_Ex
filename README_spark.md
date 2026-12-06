ex1
q1:
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-word-count")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("hdfs://" + sys.argv[1])
    counts = text_file.flatMap(lambda line: line.split(" ")) \
        .map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .filter(lambda x: len(x[0]) > 5) \
        .repartition(5)
    list_counts = counts.takeOrdered(40, key=lambda x: -x[1])
    print("----------------")
    print(*list_counts, sep="\n")
    print("----------------")

q2: ex1q2.png


ex2:
q1: 
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-word-count")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("hdfs://" + sys.argv[1])
    all_counts = text_file.flatMap(lambda line: line.split(" ")) \
        .map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .cache()
    total_distinct_words = all_counts.count()
    filtered_counts = all_counts.filter(lambda x: len(x[0]) > 5).repartition(5)
    list_counts = filtered_counts.takeOrdered(40, key=lambda x: -x[1])
    print("----------------")
    print(*list_counts, sep="\n")
    print("----------------")
    print(f"Total distinct words count: {total_distinct_words}")

q2: ex2q2.png


ex3: 
ex3.png


ex4:
q1:
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longestword <input folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-longest-word")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("s3a://" + sys.argv[1])
    longest_word = text_file.flatMap(lambda line: line.split()) \
        .map(lambda word: ''.join(c for c in word if c.isalpha())) \
        .filter(lambda word: len(word) > 0) \
        .reduce(lambda a, b: a if len(a) >= len(b) else b)
    print("----------------")
    print(f"The longest word is: '{longest_word}' (length: {len(longest_word)})")
    print("----------------")

q2: ex4q2.png


ex4:
q1:
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("count-words-in-line")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("s3a://" + sys.argv[1])
    max_line_info = text_file.map(lambda line: (len(line.split()), line)) \
        .reduce(lambda a, b: a if a[0] >= b[0] else b)
    print("----------------")
    print(f"Max word count in a single line: {max_line_info[0]}")
    print(f"Line content:\n'{max_line_info[1]}'")
    print("----------------")

q2: ex5q2.png
