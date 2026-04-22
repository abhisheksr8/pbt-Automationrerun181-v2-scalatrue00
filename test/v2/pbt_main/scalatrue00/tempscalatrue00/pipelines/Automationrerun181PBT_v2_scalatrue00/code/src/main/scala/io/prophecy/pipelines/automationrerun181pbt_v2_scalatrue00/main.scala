package io.prophecy.pipelines.automationrerun181pbt_v2_scalatrue00

import io.prophecy.libs._
import io.prophecy.pipelines.automationrerun181pbt_v2_scalatrue00.config._
import io.prophecy.pipelines.automationrerun181pbt_v2_scalatrue00.functions.UDFs._
import io.prophecy.pipelines.automationrerun181pbt_v2_scalatrue00.functions.PipelineInitCode._
import io.prophecy.pipelines.automationrerun181pbt_v2_scalatrue00.graph._
import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions._
import java.time._

object Main {

  def apply(context: Context): Unit = {
    val df_s3_source_dataset = s3_source_dataset(context)
    create_country_lookup(context, df_s3_source_dataset)
    val df_select_all_from_view =
      select_all_from_view(context, df_s3_source_dataset)
    val df_customer_info_reformat =
      customer_info_reformat(context, df_s3_source_dataset)
    val df_pass_through_dataframe =
      pass_through_dataframe(context, df_customer_info_reformat)
  }

  def main(args: Array[String]): Unit = {
    val config = ConfigurationFactoryImpl.getConfig(args)
    val spark: SparkSession = SparkSession
      .builder()
      .appName("Automationrerun181PBT_v2_scalatrue00")
      .enableHiveSupport()
      .getOrCreate()
    val context = Context(spark, config)
    spark.conf.set("prophecy.metadata.pipeline.uri",
                   "pipelines/Automationrerun181PBT_v2_scalatrue00"
    )
    spark.conf.set("spark.default.parallelism",             "4")
    spark.conf.set("spark.sql.legacy.allowUntypedScalaUDF", "true")
    registerUDFs(spark)
    MetricsCollector.instrument(spark,
                                "pipelines/Automationrerun181PBT_v2_scalatrue00"
    ) {
      apply(context)
    }
  }

}
