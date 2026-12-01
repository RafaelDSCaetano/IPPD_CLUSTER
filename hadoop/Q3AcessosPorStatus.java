import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Q3 — Quantidade de acessos por status HTTP (Hadoop MapReduce).
 */
public class Q3AcessosPorStatus extends Configured implements Tool {

    public static class StatusMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Text statusOut = new Text();
        private static final LongWritable UM = new LongWritable(1L);

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String linha = value.toString().trim();
            if (linha.isEmpty() || linha.startsWith("timestamp,")) {
                return;
            }
            String[] campos = linha.split(",");
            if (campos.length == 5) {
                statusOut.set(campos[3]);
                context.write(statusOut, UM);
            }
        }
    }

    public static class SomaReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable total = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long soma = 0L;
            for (LongWritable v : values) {
                soma += v.get();
            }
            total.set(soma);
            context.write(key, total);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: Q3AcessosPorStatus <entrada_hdfs> <saida_hdfs>");
            return 2;
        }
        Configuration conf = getConf();
        conf.set("mapreduce.output.textoutputformat.separator", ",");

        Job job = Job.getInstance(conf, "Q3 - Acessos por Status HTTP");
        job.setJarByClass(Q3AcessosPorStatus.class);

        job.setMapperClass(StatusMapper.class);
        job.setCombinerClass(SomaReducer.class);
        job.setReducerClass(SomaReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new Q3AcessosPorStatus(), args);
        System.exit(exitCode);
    }
}
