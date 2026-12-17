import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import HashingTF, Tokenizer
from pyspark.sql import SparkSession


def plot_matrix(matrix):
    labels = [
        f"TP   {matrix.tp}    Верно определена статья про Spark",
        f"TN   {matrix.tn}    Верно определена другая статья",
        f"FP   {matrix.fp}    Ложно отнесена к статьям про Spark",
        f"FN   {matrix.fn}    Пропущена статья про Spark",
    ]
    fig, ax = plt.subplots(figsize=(12, 7), dpi=120)
    fig.subplots_adjust(left=0.03, right=0.49, top=0.83, bottom=0.04)
    fig.suptitle("Классификация статей", fontsize=24, weight="bold", y=0.93)
    fig.text(0.5, 0.81, "Матрица ошибок на тестовой выборке", ha="center", fontsize=17)
    wedges, _, _ = ax.pie(
        [matrix.tp, matrix.tn, matrix.fp, matrix.fn],
        colors=["#126782", "#57499E", "#DE7520", "#BB3455"],
        startangle=90, counterclock=False,
        autopct=lambda pct: f"{pct:.0f}%" if pct else "",
        textprops={"color": "white", "fontsize": 19, "weight": "bold"},
        wedgeprops={"linewidth": 2, "edgecolor": "white"},
    )
    ax.legend(wedges, labels, loc="center left", bbox_to_anchor=(0.98, 0.5),
              frameon=False, fontsize=14, labelspacing=1.5, handlelength=1.3)
    fig.savefig("articles.png")
    plt.close(fig)


def classify(spark):
    columns = ["id", "text", "label"]
    train = spark.createDataFrame([
        (0, "a b c d e spark", 1.0),
        (1, "b d", 0.0),
        (2, "spark f g h", 1.0),
        (3, "hadoop mapreduce", 0.0),
    ], columns)
    test = spark.createDataFrame([
        (4, "spark i j k", 1.0),
        (5, "l m n", 0.0),
        (6, "spark hadoop spark", 1.0),
        (7, "apache hadoop", 0.0),
    ], columns)

    pipeline = Pipeline(stages=[
        Tokenizer(inputCol="text", outputCol="words"),
        HashingTF(inputCol="words", outputCol="features"),
        LogisticRegression(maxIter=10, regParam=0.001),
    ])
    model = pipeline.fit(train)
    predictions = model.transform(test).cache()
    print("1 — статья про Spark, 0 — другая статья")
    print("id    text                  label    p_spark    prediction")
    for row in predictions.orderBy("id").collect():
        print(f"{row.id:2}    {row.text:22}{row.label:5.0f}    "
              f"{row.probability[1]:7.4f}    {row.prediction:10.0f}")

    predictions.createOrReplaceTempView("articles")
    matrix = spark.sql("""
        SELECT
            SUM(CASE WHEN label = 1 AND prediction = 1 THEN 1 ELSE 0 END) AS tp,
            SUM(CASE WHEN label = 0 AND prediction = 0 THEN 1 ELSE 0 END) AS tn,
            SUM(CASE WHEN label = 0 AND prediction = 1 THEN 1 ELSE 0 END) AS fp,
            SUM(CASE WHEN label = 1 AND prediction = 0 THEN 1 ELSE 0 END) AS fn
        FROM articles
    """).first()
    total = matrix.tp + matrix.tn + matrix.fp + matrix.fn
    accuracy = (matrix.tp + matrix.tn) / total
    auc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(predictions)
    print("Матрица ошибок (Spark SQL)      Прогноз 1    Прогноз 0")
    print(f"Истинный класс 1                 TP = {matrix.tp}       FN = {matrix.fn}")
    print(f"Истинный класс 0                 FP = {matrix.fp}       TN = {matrix.tn}")
    print(f"Accuracy = {accuracy:.2%}    ROC AUC = {auc:.3f}")
    plot_matrix(matrix)
    print("Круговая диаграмма сохранена в articles.png")


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Spark Articles").getOrCreate()
    try:
        print("Spark Master:", spark.sparkContext.master)
        classify(spark)
    finally:
        spark.stop()
