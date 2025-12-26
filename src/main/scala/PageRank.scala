import org.apache.spark.{SparkConf, SparkContext}

object PageRank {
  def main(args: Array[String]) {
    if (args.length < 3) {
      System.err.println("用法: PageRank <输入文件> <迭代次数> <输出目录>")
      System.exit(1)
    }

    val conf = new SparkConf().setAppName("Spark PageRank")
    val sc = new SparkContext(conf)

    // 1. 加载数据并建立邻接表 RDD: (url, neighbors)
    // 假设输入格式为: url1 url2 (表示url1链接到url2)
    val lines = sc.textFile(args(0))
    val links = lines.map { line =>
      val parts = line.split("\\s+")
      (parts(0), parts(1))
    }.distinct().groupByKey().cache()

    // 2. 初始化所有页面的 Rank 值为 1.0 
    var ranks = links.mapValues(v => 1.0)

    // 3. 迭代计算 
    val iterations = args(1).toInt
    for (i <- 1 to iterations) {
      // 计算贡献分 
      val contribs = links.join(ranks).values.flatMap { case (urls, rank) =>
        val size = urls.size
        urls.map(dest => (dest, rank / size))
      }
      // 应用 PageRank 公式: 0.15 是基础分，0.85 是阻尼系数 
      ranks = contribs.reduceByKey(_ + _).mapValues(0.15 + 0.85 * _)
    }

    // 4. 保存结果
    ranks.saveAsTextFile(args(2))

    sc.stop()
  }
}
