import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Q1 — Quantidade total de acessos (Hadoop MapReduce).
 * Ignora a linha de cabecalho e soma todos os registros validos.
 */
public class Q1TotalAcessos extends Configured implements Tool {

    public static class TotalMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final Text CHAVE_TOTAL = new Text("total");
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
                context.write(CHAVE_TOTAL, UM);
            }
        }
    }

    public static class SomaCombiner extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable resultado = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long soma = 0L;
            for (LongWritable v : values) {
                soma += v.get();
            }
            resultado.set(soma);
            context.write(key, resultado);
        }
    }

    public static class TotalReducer extends Reducer<Text, LongWritable, NullWritable, LongWritable> {
        private final LongWritable resultado = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long soma = 0L;
            for (LongWritable v : values) {
                soma += v.get();
            }
            resultado.set(soma);
            context.write(NullWritable.get(), resultado);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: Q1TotalAcessos <entrada_hdfs> <saida_hdfs>");
            return 2;
        }
        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "Q1 - Total de Acessos");
        job.setJarByClass(Q1TotalAcessos.class);

        job.setMapperClass(TotalMapper.class);
        job.setCombinerClass(SomaCombiner.class);
        job.setReducerClass(TotalReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new Q1TotalAcessos(), args);
        System.exit(exitCode);
    }
}
