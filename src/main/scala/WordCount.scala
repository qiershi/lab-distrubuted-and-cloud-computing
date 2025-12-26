import org.apache.spark.{SparkConf, SparkContext}

object WordCount {
  def main(args: Array[String]) {
    // 检查输入参数
    if (args.length < 2) {
      System.err.println("用法: WordCount <输入文件> <输出目录>")
      System.exit(1)
    }

    // 初始化 Spark 配置 
    val conf = new SparkConf().setAppName("Spark WordCount")
    val sc = new SparkContext(conf)

    // 读取 HDFS 上的文件 
    val lines = sc.textFile(args(0))

    // 单词计数核心逻辑：切分、映射、规约 
    val counts = lines.flatMap(line => line.split(" "))
                      .map(word => (word, 1))
                      .reduceByKey(_ + _)

    // 将结果保存回 HDFS
    counts.saveAsTextFile(args(1))

    sc.stop()
  }
}
