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
	Status  bool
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

		status := rand.Float32() < 0.6

        // создали объект Result
	    result := Result{
		Job: job,
		Status:  status,
		Duration: duration,
	}

		if status {
		fmt.Printf("✅ Задача %v  успешно выполнена за %v\n", job, duration)
	} else {
		fmt.Printf("❌ Задача %v  завершилась с ошибкой за %v\n", job, duration)
	}

		// объект Result отправили в канал results
		results <- result
	}
}

func main() {
	const numJobs = 10
	const numWorkers = 5

	jobs := make(chan Job, numJobs)
	results := make(chan Result, numJobs)

	// cоздаем WaitGroup для ожидания завершения всех задач
	var wg sync.WaitGroup

	//  запуск пула воркеров
	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	// Создаем задачи (список), используя структуру Job
	urlJobs := []Job{
		{1, "/api/users"},
		{2, "/api/users"},
		{3, "/api/upload"},
		{4, "/api/upload"},
		{5, "/api/data"},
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

		if res.Status {
			fmt.Println(res)
		}
	}

    //fmt.Println("Результаты:", finalResults)

	// выводим финальный отчет

}
