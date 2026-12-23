document.getElementById("form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const name = document.getElementById("name").value;
  const response = await fetch(`/api/greet?name=${encodeURIComponent(name)}`);
  const { greeting } = await response.json();
  document.getElementById("greeting").textContent = greeting;
});
