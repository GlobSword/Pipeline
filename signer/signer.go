package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// SingleHash считает значение crc32(data)+"~"+crc32(md5(data)) ( конкатенация двух строк через ~), где data - то что пришло на вход (по сути - числа из первой функции)
// MultiHash считает значение crc32(th+data)) (конкатенация цифры, приведённой к строке и строки), где th=0..5 ( т.е. 6 хешей на каждое входящее значение ), потом берёт конкатенацию результатов в порядке расчета (0..5), где data - то что пришло на вход (и ушло на выход из SingleHash)
// CombineResults получает все результаты, сортирует (https://golang.org/pkg/sort/), объединяет отсортированный результат через _ (символ подчеркивания) в одну строку
// crc32 считается через функцию DataSignerCrc32
// md5 считается через DataSignerMd5

/*
	В чем подвох:
	DataSignerMd5 может одновременно вызываться только 1 раз, считается 10 мс. Если одновременно
	запустится несколько - будет перегрев на 1 сек
	DataSignerCrc32, считается 1 сек
	На все расчеты у нас 3 сек.
	Если делать в лоб, линейно - для 7 элементов это займёт почти 57 секунд
	следовательно надо это как-то распараллелить

	Результаты расчетов каждого шага, которые выводятся если отправить 2 значения (закомментировано в тесте):
*/

var Md5Mut sync.Mutex // Мьютекс для ограничения одновременных вызовов MD5

func SafeDataSignerMd5(data string) string { // Безопасная обёртка для MD5
	Md5Mut.Lock()
	defer Md5Mut.Unlock()
	return DataSignerMd5(data)
}

func ExecutePipeline(works ...job) { // фун-ия обеспечивает конвеерную обработку воркеров
	// нескольких функций, которые считают нам какую-то условную хеш-сумму от входных данных
	chans := make([]chan interface{}, len(works)+1) // Создаем каналы для связи между этапами
	for i := range chans {
		chans[i] = make(chan interface{}, 100) // Буферизованные каналы
	}

	wgroup := &sync.WaitGroup{} // Запускаем все этапы параллельно
	for i, JobFunc := range works {
		wgroup.Add(1)
		go func(JobFunc job, in, out chan interface{}) {
			defer wgroup.Done()
			defer close(out) // Закрываем выходной канал после завершения работы
			JobFunc(in, out)
		}(JobFunc, chans[i], chans[i+1])
	}
	close(chans[0]) // Закрываем первый канал после отправки всех данных
	wgroup.Wait()   // Ждем завершения всех горутин
}

func SingleHash(in, out chan interface{}) { // SingleHash считает crc32(data)+"~"+crc32(md5(data))
	wgroup := &sync.WaitGroup{}
	for input := range in { // Обрабатываем каждое входящее значение
		wgroup.Add(1)
		go func(Data interface{}) {
			defer wgroup.Done()
			DataStr := fmt.Sprintf("%v", Data)
			crc32Chan := make(chan string, 1) // Каналы для результатов параллельных вычислений
			crc32Md5Chan := make(chan string, 1)
			go func() {
				crc32Chan <- DataSignerCrc32(DataStr) // Параллельно считаем crc32(data)
			}()
			go func() {
				Md5Result := SafeDataSignerMd5(DataStr)
				crc32Md5Chan <- DataSignerCrc32(Md5Result)
			}()
			crc32Result := <-crc32Chan // Ждем оба результата и объединяем
			crc32Md5Result := <-crc32Md5Chan
			result := crc32Result + "~" + crc32Md5Result
			out <- result
		}(input)
	}
	wgroup.Wait()
}

func MultiHash(in, out chan interface{}) { // MultiHash считает crc32(th+data) для th=0..5, затем конкатенирует результаты
	wg := &sync.WaitGroup{}
	for input := range in {
		wg.Add(1)
		go func(data interface{}) {
			defer wg.Done()
			DataStr := fmt.Sprintf("%v", data)
			Result := make([]string, 6) // Канал для результатов 6 параллельных вычислений
			InnerWg := &sync.WaitGroup{}
			for t := 0; t < 6; t++ { // Запускаем 6 параллельных вычислений
				InnerWg.Add(1)
				go func(t int) {
					defer InnerWg.Done()
					tData := strconv.Itoa(t) + DataStr
					Result[t] = DataSignerCrc32(tData)
				}(t)
			}
			InnerWg.Wait()
			Results := strings.Join(Result, "") // Объединяем результаты по порядку
			out <- Results
		}(input)
	}
	wg.Wait()
}

func CombineResults(in, out chan interface{}) { // CombineResults получает все результаты, сортирует и объединяет через "_"
	var Result []string
	for input := range in {
		Result = append(Result, fmt.Sprintf("%v", input))
	}
	sort.Strings(Result)                     // Сортируем
	FinalResult := strings.Join(Result, "_") // Объединяем через "_"
	out <- FinalResult
}

func main() {

	inputData := []int{0, 1, 2, 3, 4, 5} // Создаем входной канал с тестовыми данными

	in := make(chan interface{})
	out := make(chan interface{})

	go func() { // Запускаем горутину для подачи данных
		defer close(in)
		for _, data := range inputData {
			in <- data
		}
	}()

	go ExecutePipeline(SingleHash, MultiHash, CombineResults) // Запускаем конвейер с тремя
	// этапами
	for result := range out { // Получаем и выводим результат
		fmt.Println("Финальный результат:", result)
	}
}
