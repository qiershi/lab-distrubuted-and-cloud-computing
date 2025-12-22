package com.csu;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

public class deg2friendTwice {

    /* ================= Job1 ================= */

    public static class Job1Mapper
            extends Mapper<Object, Text, Text, Text> {

        private Text outKey = new Text();
        private Text outVal = new Text();

        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] terms = value.toString().split(",|\t");
            String user = terms[0];

            // 一度好友
            for (int i = 1; i < terms.length; i++) {
                outKey.set(user + "\t" + terms[i]);
                outVal.set("deg1");
                context.write(outKey, outVal);
            }

            // 二度好友
            for (int i = 1; i < terms.length; i++) {
                for (int j = 1; j < terms.length; j++) {
                    if (i != j) {
                        outKey.set(terms[i] + "\t" + terms[j]);
                        outVal.set("deg2");
                        context.write(outKey, outVal);
                    }
                }
            }
        }
    }

    public static class Job1Reducer
            extends Reducer<Text, Text, Text, Text> {

        private Text outKey = new Text();
        private Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            boolean isDirectFriend = false;
            int count = 0;

            for (Text val : values) {
                if ("deg1".equals(val.toString())) {
                    isDirectFriend = true;
                    break;
                } else {
                    count++;
                }
            }

            if (!isDirectFriend && count > 0) {
                String[] pair = key.toString().split("\t");
                outKey.set(pair[0]);
                outVal.set(pair[1] + "\t" + count);
                context.write(outKey, outVal);
            }
        }
    }

    /* ================= Job2 ================= */

    public static class Job2Mapper
            extends Mapper<Object, Text, Text, Text> {

        private Text outKey = new Text();
        private Text outVal = new Text();

        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            String[] parts = value.toString().split("\t");
            if (parts.length == 3) {
                outKey.set(parts[0]);
                outVal.set(parts[1] + "\t" + parts[2]);
                context.write(outKey, outVal);
            }
        }
    }

    public static class Job2Reducer
            extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            Map<String, Integer> map = new HashMap<String, Integer>();

            for (Text val : values) {
                String[] parts = val.toString().split("\t");
                map.put(parts[0], Integer.parseInt(parts[1]));
            }

            List<Map.Entry<String, Integer>> list =
                    new ArrayList<Map.Entry<String, Integer>>(map.entrySet());

            // JDK 7 排序写法（不能用 lambda）
            Collections.sort(list,
                    new Comparator<Map.Entry<String, Integer>>() {
                        @Override
                        public int compare(
                                Map.Entry<String, Integer> o1,
                                Map.Entry<String, Integer> o2) {
                            return o2.getValue() - o1.getValue();
                        }
                    });

            StringBuilder sb = new StringBuilder();
            int cnt = 0;
            for (Map.Entry<String, Integer> e : list) {
                sb.append(e.getKey()).append(",");
                cnt++;
                if (cnt == 10) break;
            }

            if (sb.length() > 0) {
                sb.deleteCharAt(sb.length() - 1);
            }

            context.write(key, new Text(sb.toString()));
        }
    }

    /* ================= main ================= */

    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();
        String[] otherArgs =
                new GenericOptionsParser(conf, args).getRemainingArgs();

        if (otherArgs.length != 2) {
            System.err.println("Usage: deg2friendTwice <in> <out>");
            System.exit(2);
        }

        Path tempDir =
                new Path("deg2friend-temp-" + new Random().nextInt());

        Job job1 = Job.getInstance(conf, "deg2friend-job1");
        job1.setJarByClass(deg2friendTwice.class);
        job1.setMapperClass(Job1Mapper.class);
        job1.setReducerClass(Job1Reducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job1, new Path(otherArgs[0]));
        FileOutputFormat.setOutputPath(job1, tempDir);

        if (job1.waitForCompletion(true)) {

            Job job2 = Job.getInstance(conf, "deg2friend-job2");
            job2.setJarByClass(deg2friendTwice.class);
            job2.setMapperClass(Job2Mapper.class);
            job2.setReducerClass(Job2Reducer.class);
            job2.setOutputKeyClass(Text.class);
            job2.setOutputValueClass(Text.class);

            FileInputFormat.addInputPath(job2, tempDir);
            FileOutputFormat.setOutputPath(
                    job2, new Path(otherArgs[1]));

            FileSystem.get(conf).deleteOnExit(tempDir);

            System.exit(job2.waitForCompletion(true) ? 0 : 1);
        }

        System.exit(1);
    }
}
