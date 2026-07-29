package main

import(
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Job struct {
	ID int
	URL string
}

type Result struct {
	Job Job
	Status  string
	Duration time.Duration
}

func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done() // Сообщаем, что воркер завершил работу

	for job := range jobs {
		// fmt.Printf("Воркер %d начал обработку задачи %v\n", id, job)

		// имитация полезной нагрузки
		// time.Sleep(time.Second)
		duration := time.Duration(rand.Intn(3)+1) * time.Second
	    time.Sleep(duration)


        // создали объект Result
	    result := Result{
		Job: job,
		Status:  "Обработан",
		Duration: duration,
	}

	// лучше отделять обработку от отчетов
		//if status {
		//fmt.Printf("✅ Задача %v  успешно выполнена за %v\n", job, duration)
	//} else {
		//fmt.Printf("❌ Задача %v  завершилась с ошибкой за %v\n", job, duration)
	//}

		// объект Result отправили в канал results
		results <- result
	}
}

func main() {
	const numWorkers = 5

	// Создаем задачи (список), используя структуру Job
	urlJobs := []Job{
		{1, "https://security.microsoft.com/attacksimulator"},
		{2, "https://security.microsoft.com/attacksimulationreport"},
		{3, "https://security.microsoft.com/trainingassignments"},
		{4, "http://asttrainingfdendpoint-a6fva0cjbsbbereq.b02.azurefd.net/"},
		{5, "http://asttrainingfdendpoint-a6fva0cjbsbbereq.b02.azurefd.net/"},
		{6, "https://security.microsoft.com/attacksimulator"},
		{7, "https://security.microsoft.com/attacksimulationreport"},
		{8, "https://security.microsoft.com/trainingassignments"},
		{9, "http://asttrainingfdendpoint-a6fva0cjbsbbereq.b02.azurefd.net/"},
	}

	jobs := make(chan Job, )
	results := make(chan Result, len(urlJobs))

	// cоздаем WaitGroup для ожидания завершения всех задач
	var wg sync.WaitGroup

	//  запуск пула воркеров
	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	//  отправка задач в канал
	for _, j := range urlJobs {
		jobs <- j
	}
	close(jobs) // Закрываем канал, чтобы воркеры знали, что задач больше нет

	// после завершения всех горутин закрываем выходной канал
	go func() {
		wg.Wait()
		close(results)
	}()

	var finalResults []Result

	// сбор результатов
	for res := range results {
		finalResults = append(finalResults, res)
	}

   // fmt.Println("Результаты:", finalResults)

	// выводим финальный отчет
	var totalDuration time.Duration
    n := 0
    fmt.Println("-----Финальный отчет:-----")
	for _, result := range finalResults {
		totalDuration = totalDuration + result.Duration
		//totalDuration += result.Duration
		if result.Status == "Обработан"{
			n++ // n = n + 1
		}
        fmt.Printf("URL: %s, Статус: %s, Время выполнения: %v\n", result.Job.URL, result.Status, result.Duration)
        }

	average := totalDuration / time.Duration(len(finalResults))

    fmt.Println("-----Статистика логов:-----")
    fmt.Println("Всего запросов: ", len(urlJobs))
	fmt.Println("Количество успешных операций: ", n)
	fmt.Println("Суммарное время ответов:", totalDuration)
    fmt.Println("Среднее время ответа: ", average)
}

