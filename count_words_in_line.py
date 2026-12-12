import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count-words-in-line")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    line_counts = text_file.map(
        lambda line: (line, len(line.split()))
    )

    longest_line = line_counts.reduce(
        lambda a, b: a if a[1] >= b[1] else b
    )

    print("Line with the most words:", longest_line[0])
    print("Number of words:", longest_line[1])
